// Apache-2.0, like the rest of this crate.

// A host I/O transport outside the Actor execution domain, as `bucket.rs`'s
// clients are: the timers here bound network waits, not decisions.
#![allow(clippy::disallowed_methods)]

//! The object-store transport for reads whose body streams to a consumer
//! that sets its own pace: an R2 binding's `get`, whose body a Worker hands
//! to its client.
//!
//! The fleet client bounds every request by a TOTAL time (`bucket.rs`,
//! `with_timeout(15 s)`), which reqwest applies "from when the request starts
//! connecting until the response body has finished". A body read through
//! backpressure by a slow client therefore failed after 15 s however steadily
//! it moved; object_store then re-requested the rest (bounded by the retry
//! config: two retries, 30 s), so a big object reached a slow client cut off
//! after 30-47 s with a 200 status. Seen live: 17.9 of 31.4 MB at 500 KB/s.
//!
//! This transport is object_store's own reqwest client built from the same
//! [`ClientOptions`] with only the total timeout removed (connect timeout,
//! TLS, proxy, user agent, pool and address shuffling are untouched), plus
//! two IDLE bounds of the same length: the response headers must arrive
//! within it, and while the reader waits for body bytes, none arriving
//! within it is a stall. Time the reader spends not reading is never
//! counted, so a slow but moving download is never cut, and a stalled
//! upstream still fails, as a `Timeout`.
//!
//! A slow reader holds the bucket connection at a zero TCP window for as long
//! as it is slow, and the bucket side may then resume late or drop the
//! connection (seen with MinIO: persist-timer gaps of 10+ s and resets on 20
//! concurrent 300 KB/s downloads). object_store resumes a failed body only
//! inside its retry window (two retries within 30 s of the GET's start,
//! object_store client/retry.rs `exhausted`), so a long download needs more:
//! [`resuming`] reopens the body from the next byte with a ranged GET pinned
//! to the object's ETag (If-Match), at any point of the download, as long as
//! each resume makes progress; an object replaced meanwhile fails the read
//! instead of mixing versions.

use std::future::Future;
use std::pin::Pin;
use std::task::Context;
use std::task::Poll;
use std::time::Duration;

use bytes::Bytes;
use futures_util::stream::BoxStream;
use futures_util::StreamExt;
use hyper::body::Body;
use hyper::body::Frame;
use hyper::body::SizeHint;
use object_store::client::HttpClient;
use object_store::client::HttpConnector;
use object_store::client::HttpError;
use object_store::client::HttpErrorKind;
use object_store::client::HttpRequest;
use object_store::client::HttpResponse;
use object_store::client::HttpResponseBody;
use object_store::client::HttpService;
use object_store::client::ReqwestConnector;
use object_store::ClientOptions;
use object_store::GetOptions;
use object_store::GetRange;
use object_store::ObjectStore;

/// No response headers, or no body bytes while the reader waits, for this
/// long is a stall. The fleet client's per-request bound, now per wait.
pub(crate) const STREAM_IDLE_TIMEOUT: Duration = Duration::from_secs(15);

/// An [`HttpConnector`] for [`STREAM_IDLE_TIMEOUT`]-bounded streaming reads.
#[derive(Debug, Clone, Copy)]
pub(crate) struct IdleTimeoutConnector {
    pub(crate) idle: Duration,
}

impl Default for IdleTimeoutConnector {
    fn default() -> Self {
        Self {
            idle: STREAM_IDLE_TIMEOUT,
        }
    }
}

impl HttpConnector for IdleTimeoutConnector {
    fn connect(&self, options: &ClientOptions) -> object_store::Result<HttpClient> {
        let inner =
            ReqwestConnector::default().connect(&options.clone().with_timeout_disabled())?;
        Ok(idle_bounded(inner, self.idle))
    }
}

/// `inner` with this module's bounds: the response headers within `idle`, no
/// body bytes while the reader waits for `idle` is a stall, and a retry or
/// resume answered from anywhere but the byte it asked for is refused.
/// `inner` must bound no whole request and no single read itself; these
/// bounds replace both.
///
/// [`IdleTimeoutConnector`]
/// builds `inner` from the process's [`ClientOptions`]; a remote bucket hands
/// its own client instead (one per endpoint + key, `r2_store`; HTTP/1.1 only
/// like the fleet's, `remote_base_builder`), so its streamed reads get the
/// fleet binding's idle bounds and range check.
pub(crate) fn idle_bounded(inner: HttpClient, idle: Duration) -> HttpClient {
    HttpClient::new(IdleTimeoutService { inner, idle })
}

/// Hands object_store a client
/// built elsewhere, as it is (its options are already in it).
#[derive(Debug)]
pub(crate) struct GivenClient(pub(crate) HttpClient);

impl HttpConnector for GivenClient {
    fn connect(&self, _options: &ClientOptions) -> object_store::Result<HttpClient> {
        Ok(self.0.clone())
    }
}

#[derive(Debug)]
struct IdleTimeoutService {
    inner: HttpClient,
    idle: Duration,
}

#[async_trait::async_trait]
impl HttpService for IdleTimeoutService {
    async fn call(&self, request: HttpRequest) -> Result<HttpResponse, HttpError> {
        let from = range_start(&request);
        let response = match tokio::time::timeout(self.idle, self.inner.execute(request)).await {
            Ok(response) => response?,
            Err(_) => return Err(stalled("response headers", self.idle)),
        };
        // A read from byte `from` > 0 is a retry or resume of a body already
        // partly delivered. object_store checks the first answer's range but
        // not those of its own body retries (re-review V3 L1), so check them
        // all here: only a 206 that starts where asked continues the body.
        if let Some(from) = from.filter(|from| *from > 0) {
            if response.status().is_success() && content_range_start(&response) != Some(from) {
                return Err(HttpError::new(
                    HttpErrorKind::Decode,
                    std::io::Error::other(format!(
                        "asked for bytes from {from}, got {} {}",
                        response.status(),
                        response
                            .headers()
                            .get(hyper::header::CONTENT_RANGE)
                            .and_then(|value| value.to_str().ok())
                            .unwrap_or("(no Content-Range)")
                    )),
                ));
            }
        }
        let (parts, body) = response.into_parts();
        let body = HttpResponseBody::new(IdleTimeoutBody::new(body, self.idle));
        Ok(HttpResponse::from_parts(parts, body))
    }
}

/// The first byte a GET asks for with `Range: bytes=N-...` (not a suffix).
fn range_start(request: &HttpRequest) -> Option<u64> {
    let spec = request.headers().get(hyper::header::RANGE)?.to_str().ok()?;
    let (first, _) = spec.trim().strip_prefix("bytes=")?.split_once('-')?;
    first.trim().parse().ok()
}

/// The first byte a 206 says it carries (`Content-Range: bytes N-M/S`).
fn content_range_start(response: &HttpResponse) -> Option<u64> {
    if response.status() != hyper::StatusCode::PARTIAL_CONTENT {
        return None;
    }
    let spec = response
        .headers()
        .get(hyper::header::CONTENT_RANGE)?
        .to_str()
        .ok()?;
    let (first, _) = spec.trim().strip_prefix("bytes ")?.split_once('-')?;
    first.trim().parse().ok()
}

fn stalled(what: &str, idle: Duration) -> HttpError {
    HttpError::new(
        HttpErrorKind::Timeout,
        std::io::Error::new(
            std::io::ErrorKind::TimedOut,
            format!("no {what} for {} s", idle.as_secs()),
        ),
    )
}

/// How late after its deadline a stall timer may be polled and still count as
/// having woken a waiting reader. A reader that waits is woken by the timer at
/// the deadline (give or take scheduling); a later poll means the reader had
/// stopped waiting after a poll that found nothing, and that time is not the
/// upstream's fault.
const WAKE_SLACK: Duration = Duration::from_secs(2);

/// A response body that fails when the reader waits [`IdleTimeoutBody::idle`]
/// for a frame that does not come. The timer runs only between a poll that
/// found nothing and the next frame; a frame disarms it, a reader that stops
/// polling (backpressure) never arms it, and a reader that comes back long
/// after the deadline (it had stopped waiting) starts it over.
pub(crate) struct IdleTimeoutBody<B> {
    inner: B,
    idle: Duration,
    waiting: Option<Pin<Box<tokio::time::Sleep>>>,
}

impl<B> IdleTimeoutBody<B> {
    pub(crate) fn new(inner: B, idle: Duration) -> Self {
        Self {
            inner,
            idle,
            waiting: None,
        }
    }
}

impl<B> Body for IdleTimeoutBody<B>
where
    B: Body<Data = Bytes, Error = HttpError> + Unpin,
{
    type Data = Bytes;
    type Error = HttpError;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, HttpError>>> {
        let this = &mut *self;
        if let Poll::Ready(frame) = Pin::new(&mut this.inner).poll_frame(cx) {
            this.waiting = None;
            return Poll::Ready(frame);
        }
        let idle = this.idle;
        let waiting = this
            .waiting
            .get_or_insert_with(|| Box::pin(tokio::time::sleep(idle)));
        if waiting.as_mut().poll(cx).is_ready() {
            let late = tokio::time::Instant::now().saturating_duration_since(waiting.deadline());
            if late > WAKE_SLACK {
                // The reader was away, not waiting: measure from now.
                let mut again = Box::pin(tokio::time::sleep(idle));
                let _ = again.as_mut().poll(cx);
                this.waiting = Some(again);
                return Poll::Pending;
            }
            this.waiting = None;
            return Poll::Ready(Some(Err(stalled("body bytes", idle))));
        }
        Poll::Pending
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.inner.size_hint()
    }
}

/// Resumes in a row that each delivered less than [`RESUME_PROGRESS_BYTES`]
/// before failing again: past this, the read fails. A true stall therefore
/// ends after `RESUMES_WITHOUT_PROGRESS + 1` stall bounds.
pub(crate) const RESUMES_WITHOUT_PROGRESS: u32 = 5;
/// A resume that delivered at least this much made progress: the count of
/// resumes in a row starts over, so a long download survives any number of
/// dropped connections as long as it keeps moving.
pub(crate) const RESUME_PROGRESS_BYTES: u64 = 1 << 20;
/// A backstop on resumes per read, whatever the progress.
pub(crate) const RESUMES_MAX: u32 = 1000;

/// Where a resumable read stands. See [`resuming`].
pub(crate) struct Resume {
    pub(crate) store: std::sync::Arc<dyn ObjectStore>,
    pub(crate) path: object_store::path::Path,
    /// The ETag of the version being read; every resume is pinned to it.
    pub(crate) etag: String,
    /// The next byte the reader has not had yet.
    pub(crate) next: u64,
    /// One past the last byte of the range being read.
    pub(crate) end: u64,
    /// For error messages: what the reader was reading.
    pub(crate) label: String,
}

/// The body of a read whose first response is `first`: on any body error, or
/// an end before `end`, it asks for the rest -- `Range: bytes=next-(end-1)`
/// with `If-Match: etag` -- and carries on from there, so the reader sees one
/// unbroken body. object_store validates the ranged answer (206, the
/// Content-Range asked for); a 412 means the object was replaced and the read
/// fails, as does a deleted object, and so does a read that failed
/// [`RESUMES_WITHOUT_PROGRESS`] times in a row without delivering
/// [`RESUME_PROGRESS_BYTES`] in between. Nothing is buffered here: each
/// chunk is handed on as it arrives.
pub(crate) fn resuming(
    first: BoxStream<'static, object_store::Result<Bytes>>,
    resume: Resume,
) -> BoxStream<'static, Result<Vec<u8>, String>> {
    struct State {
        inner: Option<BoxStream<'static, object_store::Result<Bytes>>>,
        at: Resume,
        /// Bytes delivered since the last resume.
        since: u64,
        /// Resumes in a row without progress.
        strikes: u32,
        resumes: u32,
        done: bool,
    }
    let state = State {
        inner: Some(first),
        at: resume,
        since: 0,
        strikes: 0,
        resumes: 0,
        done: false,
    };
    futures_util::stream::unfold(state, |mut st| async move {
        if st.done {
            return None;
        }
        loop {
            let cause = match st.inner.as_mut() {
                Some(inner) => match inner.next().await {
                    // Never pass on a byte beyond the range: object_store's
                    // own body retry does not check the range it gets back
                    // (re-review V3 L1), so an answer that ignored Range
                    // would otherwise run on and end "cleanly" too long.
                    Some(Ok(bytes))
                        if st.at.next.saturating_add(bytes.len() as u64) > st.at.end =>
                    {
                        st.done = true;
                        let message = format!(
                            "{}: the body ran past its range (byte {} + {} > {})",
                            st.at.label,
                            st.at.next,
                            bytes.len(),
                            st.at.end
                        );
                        return Some((Err(message), st));
                    }
                    Some(Ok(bytes)) => {
                        st.at.next += bytes.len() as u64;
                        st.since += bytes.len() as u64;
                        return Some((Ok(bytes.to_vec()), st));
                    }
                    None if st.at.next >= st.at.end => return None,
                    None => format!("the body ended at byte {} of {}", st.at.next, st.at.end),
                    Some(Err(error)) => error.to_string(),
                },
                // Not reached: a failed resume either opens a body or ends the read.
                None => "no open body".to_string(),
            };
            st.inner = None;
            // Resume until a body is open again, or give up.
            let mut cause = cause;
            loop {
                if st.since >= RESUME_PROGRESS_BYTES {
                    st.strikes = 0;
                }
                st.since = 0;
                if st.strikes >= RESUMES_WITHOUT_PROGRESS || st.resumes >= RESUMES_MAX {
                    st.done = true;
                    let message = format!(
                        "{}: {cause} (at byte {} of {}, after {} resumes)",
                        st.at.label, st.at.next, st.at.end, st.resumes
                    );
                    return Some((Err(message), st));
                }
                if st.strikes > 0 {
                    let backoff = Duration::from_millis(250 << st.strikes.min(3));
                    tokio::time::sleep(backoff).await;
                }
                st.strikes += 1;
                st.resumes += 1;
                tracing::info!(
                    event = "r2_read_resumed",
                    path = %st.at.path,
                    offset = st.at.next,
                    end = st.at.end,
                    resumes = st.resumes,
                    in_a_row = st.strikes,
                    cause = %cause,
                    "resuming a streamed read from its next byte"
                );
                let options = GetOptions {
                    range: Some(GetRange::Bounded(st.at.next..st.at.end)),
                    if_match: Some(st.at.etag.clone()),
                    ..GetOptions::default()
                };
                match st.at.store.get_opts(&st.at.path, options).await {
                    Ok(result) if result.range.start == st.at.next => {
                        st.inner = Some(result.into_stream());
                        break;
                    }
                    Ok(result) => {
                        cause = format!(
                            "a resume answered bytes {}..{}, not from {}",
                            result.range.start, result.range.end, st.at.next
                        );
                    }
                    Err(object_store::Error::Precondition { .. }) => {
                        st.done = true;
                        let message = format!(
                            "{}: the object changed while it was read (at byte {} of {})",
                            st.at.label, st.at.next, st.at.end
                        );
                        return Some((Err(message), st));
                    }
                    Err(object_store::Error::NotFound { .. }) => {
                        st.done = true;
                        let message = format!(
                            "{}: the object was deleted while it was read (at byte {} of {})",
                            st.at.label, st.at.next, st.at.end
                        );
                        return Some((Err(message), st));
                    }
                    Err(error) => cause = format!("resume: {error}"),
                }
            }
        }
    })
    .boxed()
}

#[cfg(test)]
mod tests;
