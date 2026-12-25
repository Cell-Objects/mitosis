use bytes::Bytes;
use cellobjects::host_channels::Withdrawal;
use cellobjects::js::HttpChunkStream;
use cellobjects_engine_wire::conn::Conn;
use cellobjects_engine_wire::conn::EngineSide;
use cellobjects_engine_wire::conn::Owner;
use cellobjects_engine_wire::conn::RecvStream;
use cellobjects_engine_wire::conn::SendStream;
use cellobjects_engine_wire::conn::StreamError;
use cellobjects_engine_wire::v1;
use cellobjects_engine_wire::v1::StreamCode;
use futures_util::StreamExt;

pub fn incoming(body: RecvStream) -> HttpChunkStream {
    chunks(body, |error| format!("the request body failed: {error}"))
}

pub fn response(body: RecvStream) -> HttpChunkStream {
    chunks(body, |_| RESPONSE_CUT.to_string())
}

const RESPONSE_CUT: &str = "response stream: error decoding response body";

pub fn abortable_response(
    body: RecvStream,
    aborted: tokio::sync::oneshot::Receiver<Withdrawal>,
) -> HttpChunkStream {
    reader(Reader {
        body: Some(body),
        aborted: Some(aborted),
        cut: |_| RESPONSE_CUT.to_string(),
    })
}

fn chunks(body: RecvStream, cut: fn(StreamError) -> String) -> HttpChunkStream {
    reader(Reader {
        body: Some(body),
        aborted: None,
        cut,
    })
}

fn reader(reader: Reader) -> HttpChunkStream {
    Box::pin(futures_util::stream::unfold(
        reader,
        |mut reader| async move {
            let next = reader.next().await?;
            Some((next, reader))
        },
    ))
}

struct Reader {
    body: Option<RecvStream>,
    aborted: Option<tokio::sync::oneshot::Receiver<Withdrawal>>,
    cut: fn(StreamError) -> String,
}

enum Step {
    Aborted(bool),
    Read(Result<Option<Vec<u8>>, StreamError>),
}

impl Reader {
    async fn next(&mut self) -> Option<Result<Vec<u8>, String>> {
        loop {
            let Self { body, aborted, .. } = self;
            let reader = body.as_mut()?;
            let fired = async {
                match aborted.as_mut() {
                    Some(aborted) => aborted.await == Ok(Withdrawal::Aborted),
                    None => std::future::pending().await,
                }
            };
            let step = tokio::select! {
                biased;
                fired = fired => Step::Aborted(fired),
                next = reader.next() => Step::Read(next.map(|chunk| chunk.map(|chunk| chunk.data.to_vec()))),
            };
            match step {
                Step::Aborted(fired) => {
                    self.aborted = None;
                    if fired {
                        self.body.take()?.cancel(StreamCode::Cancelled);
                        return Some(Err("the call was aborted".to_string()));
                    }
                }
                Step::Read(Ok(Some(chunk))) => return Some(Ok(chunk)),
                Step::Read(Ok(None)) => {
                    self.body = None;
                    return None;
                }
                Step::Read(Err(error)) => {
                    self.body = None;
                    return Some(Err((self.cut)(error)));
                }
            }
        }
    }
}

impl Drop for Reader {
    fn drop(&mut self) {
        let Some(body) = self.body.take() else {
            return;
        };
        let aborted = self
            .aborted
            .as_mut()
            .is_some_and(|aborted| aborted.try_recv() == Ok(Withdrawal::Aborted));
        if aborted {
            body.cancel(StreamCode::Cancelled);
        } else if cellobjects::http_streams::dropping_unread() {
            body.cancel(StreamCode::Expired);
        }
    }
}

pub fn outgoing(
    conn: &Conn<EngineSide>,
    owner: Owner,
    runtime: &tokio::runtime::Handle,
    chunks: HttpChunkStream,
) -> Result<u64, StreamError> {
    outgoing_sized(conn, owner, runtime, chunks, None)
}

pub fn outgoing_sized(
    conn: &Conn<EngineSide>,
    owner: Owner,
    runtime: &tokio::runtime::Handle,
    chunks: HttpChunkStream,
    length: Option<u64>,
) -> Result<u64, StreamError> {
    outgoing_then(conn, owner, runtime, chunks, length, || {})
}

pub fn outgoing_then(
    conn: &Conn<EngineSide>,
    owner: Owner,
    runtime: &tokio::runtime::Handle,
    chunks: HttpChunkStream,
    length: Option<u64>,
    done: impl FnOnce() + Send + 'static,
) -> Result<u64, StreamError> {
    let out = match conn.open_stream(owner, length) {
        Ok(out) => out,
        Err(failure) => {
            done();
            return Err(failure);
        }
    };
    let handle = out.handle();
    runtime.spawn(async move {
        pump(out, chunks).await;
        done();
    });
    Ok(handle)
}

async fn pump(mut out: SendStream, mut chunks: HttpChunkStream) {
    loop {
        let next = cellobjects::asyncrt::select_biased! {
            "a reader that left stops a Worker that is quiet, and gets nothing more";
            _ = out.gone() => return,
            next = chunks.next() => next,
        };
        match next {
            Some(Ok(chunk)) => {
                if out.write(Bytes::from(chunk)).await.is_err() {
                    return;
                }
            }
            Some(Err(message)) => return out.reset(StreamCode::Upstream, &message),
            None => {
                let _ = out.end();
                return;
            }
        }
    }
}

pub const RPC_INLINE: usize = 1 << 20;

pub const RPC_MAX: u64 = 33 << 20;

pub enum RpcValue {
    Inline(v1::rpc_data::Kind),
    Stream(SendStream, Bytes),
}

impl RpcValue {
    pub fn v8(conn: &Conn<EngineSide>, owner: Owner, bytes: Bytes) -> Result<Self, StreamError> {
        if bytes.len() <= RPC_INLINE {
            return Ok(Self::Inline(v1::rpc_data::Kind::V8(bytes)));
        }
        let out = conn.open_stream(owner, Some(bytes.len() as u64))?;
        Ok(Self::Stream(out, bytes))
    }

    pub fn kind(&self) -> v1::rpc_data::Kind {
        match self {
            Self::Inline(kind) => kind.clone(),
            Self::Stream(out, _) => v1::rpc_data::Kind::V8Stream(out.handle()),
        }
    }

    pub fn send(
        self,
        runtime: &tokio::runtime::Handle,
        until: impl std::future::Future<Output = ()> + Send + 'static,
    ) {
        if let Self::Stream(mut out, bytes) = self {
            runtime.spawn(async move {
                let write = async {
                    if out.write(bytes).await.is_ok() {
                        let _ = out.end();
                    }
                };
                tokio::select! {
                    biased;
                    () = write => {}
                    () = until => {}
                }
            });
        }
    }
}

pub async fn read_rpc_value(mut stream: RecvStream) -> Result<Bytes, String> {
    let Some(length) = stream.length() else {
        stream.cancel(StreamCode::Limit);
        return Err("an RPC value stream must declare its length".to_string());
    };
    if length > RPC_MAX {
        stream.cancel(StreamCode::Limit);
        return Err(format!(
            "an RPC value of {length} bytes is over the limit of {RPC_MAX} bytes"
        ));
    }
    let length = length as usize;
    let mut value = bytes::BytesMut::with_capacity(length);
    loop {
        let next = stream.next().await;
        match next {
            Ok(Some(chunk)) if value.len() + chunk.data.len() > length => {
                drop(chunk);
                stream.cancel(StreamCode::LengthMismatch);
                return Err(format!(
                    "the RPC value is longer than its declared {length} bytes"
                ));
            }
            Ok(Some(chunk)) => value.extend_from_slice(&chunk.data),
            Ok(None) => return Ok(value.freeze()),
            Err(error) => return Err(format!("the RPC value did not arrive whole: {error}")),
        }
    }
}

