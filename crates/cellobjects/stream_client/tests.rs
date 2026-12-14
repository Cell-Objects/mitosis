// Apache-2.0.
//
// Slow readers, stalled upstreams, many readers at once and readers that walk
// away, against a minimal S3 stand-in on a loopback socket that serves a
// deterministic byte pattern, honours `Range`, and counts what it wrote.

use std::net::SocketAddr;
use std::sync::atomic::AtomicI64;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;
use std::time::Instant;

use futures_util::Stream;
use futures_util::StreamExt;
use object_store::aws::AmazonS3Builder;
use object_store::path::Path;
use object_store::ClientOptions;
use object_store::GetOptions;
use object_store::GetRange;
use object_store::ObjectStore;
use object_store::RetryConfig;
use tokio::io::AsyncReadExt;
use tokio::io::AsyncWriteExt;

use super::IdleTimeoutConnector;
use super::STREAM_IDLE_TIMEOUT;
use crate::bucket::BlobConditions;
use crate::bucket::BlobRange;
use crate::bucket::BlobRead;
use crate::bucket::Bucket;
use crate::bucket::StaticCredentials;

const MIB: u64 = 1 << 20;

/// The byte at `offset`: splitmix64 of the 8-byte word index, so the pattern
/// never repeats (re-review R-A8: the old one repeated every 128 KiB, and a
/// duplicated or skipped aligned block would have compared equal).
fn pattern(offset: u64) -> u8 {
    let mut z = (offset >> 3).wrapping_add(0x9E37_79B9_7F4A_7C15);
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^= z >> 31;
    (z >> ((offset & 7) * 8)) as u8
}

#[test]
fn the_test_pattern_does_not_repeat() {
    // No 64-KiB-aligned block of the first 64 MiB equals another one, and a
    // block shifted by any power of two up to 32 MiB differs from the original.
    let block = |start: u64| (start..start + 4096).map(pattern).collect::<Vec<u8>>();
    let first = block(0);
    let mut shift = 4096u64;
    while shift <= 32 * MIB {
        assert_ne!(first, block(shift), "repeats after {shift} bytes");
        shift *= 2;
    }
    let mut seen = std::collections::HashSet::new();
    for k in 0..1024u64 {
        assert!(seen.insert(block(k * 64 * 1024)), "block {k} repeats");
    }
}

#[derive(Clone, Copy, Debug)]
enum Mode {
    /// Serve every request in full, as fast as the reader takes it.
    Serve,
    /// The first request stops after this many body bytes; every later one
    /// (a retry or resume of the rest) stops before its first byte. The
    /// connection stays open and silent until the client closes it.
    StallAfter(u64),
    /// Read the request and never answer.
    NoHeaders,
    /// Every request closes its connection after this many body bytes.
    DropEvery(u64),
    /// The first request closes after the first number of bytes, every later
    /// one after the second: resumes that never make real progress.
    DropThenDrop(u64, u64),
    /// The first request closes after this many bytes; meanwhile the object
    /// is replaced (a new ETag), so a resume pinned to the old one gets 412.
    ReplacedAfter(u64),
    /// The first request sends this many bytes, goes silent for the given
    /// time, then sends the rest.
    PauseAfter(u64, Duration),
    /// The first request closes after this many bytes; every later one
    /// ignores Range (and If-Match) and answers 200 with the whole object.
    IgnoreRangeAfter(u64),
}

enum Cut {
    None,
    Stall(u64),
    Drop(u64),
    Pause(u64, Duration),
}

impl Mode {
    /// (the object's ETag for this request, how its body is cut)
    fn plan(self, index: u64) -> (&'static str, Cut) {
        match self {
            Mode::Serve | Mode::NoHeaders => ("\"etag-1\"", Cut::None),
            Mode::StallAfter(bytes) => {
                ("\"etag-1\"", Cut::Stall(if index == 0 { bytes } else { 0 }))
            }
            Mode::DropEvery(bytes) => ("\"etag-1\"", Cut::Drop(bytes)),
            Mode::DropThenDrop(first, later) => (
                "\"etag-1\"",
                Cut::Drop(if index == 0 { first } else { later }),
            ),
            Mode::ReplacedAfter(bytes) if index == 0 => ("\"etag-1\"", Cut::Drop(bytes)),
            Mode::ReplacedAfter(_) => ("\"etag-2\"", Cut::None),
            Mode::PauseAfter(bytes, pause) if index == 0 => {
                ("\"etag-1\"", Cut::Pause(bytes, pause))
            }
            Mode::PauseAfter(..) => ("\"etag-1\"", Cut::None),
            Mode::IgnoreRangeAfter(bytes) if index == 0 => ("\"etag-1\"", Cut::Drop(bytes)),
            Mode::IgnoreRangeAfter(_) => ("\"etag-1\"", Cut::None),
        }
    }
}

#[derive(Default)]
struct Stats {
    requests: AtomicU64,
    written: AtomicU64,
    open: AtomicI64,
    /// Connections that ended because the client went away mid-body.
    abandoned: AtomicU64,
    /// Per request: its Range and If-Match headers, as received.
    heads: std::sync::Mutex<Vec<(Option<String>, Option<String>)>>,
}

struct Fake {
    addr: SocketAddr,
    stats: Arc<Stats>,
}

async fn fake_s3(size: u64, mode: Mode) -> Fake {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let stats = Arc::new(Stats::default());
    let accepting = stats.clone();
    tokio::spawn(async move {
        loop {
            let Ok((socket, _)) = listener.accept().await else {
                return;
            };
            let stats = accepting.clone();
            tokio::spawn(async move {
                stats.open.fetch_add(1, Ordering::SeqCst);
                connection(socket, size, mode, &stats).await;
                stats.open.fetch_sub(1, Ordering::SeqCst);
            });
        }
    });
    Fake { addr, stats }
}

/// Wait until the peer closes the socket.
async fn until_closed(socket: &mut tokio::net::TcpStream) {
    let mut sink = [0u8; 1024];
    while matches!(socket.read(&mut sink).await, Ok(n) if n > 0) {}
}

async fn connection(mut socket: tokio::net::TcpStream, size: u64, mode: Mode, stats: &Stats) {
    let mut pending = Vec::new();
    loop {
        let end = loop {
            if let Some(end) = pending.windows(4).position(|w| w == b"\r\n\r\n") {
                break end;
            }
            let mut buf = [0u8; 4096];
            match socket.read(&mut buf).await {
                Ok(0) | Err(_) => return,
                Ok(n) => pending.extend_from_slice(&buf[..n]),
            }
        };
        let head = String::from_utf8_lossy(&pending[..end]).to_ascii_lowercase();
        pending.drain(..end + 4);
        let index = stats.requests.fetch_add(1, Ordering::SeqCst);
        let header_value = |name: &str| {
            head.lines()
                .find_map(|line| line.strip_prefix(name).map(|v| v.trim().to_string()))
        };
        stats
            .heads
            .lock()
            .unwrap()
            .push((header_value("range:"), header_value("if-match:")));
        if let Mode::NoHeaders = mode {
            until_closed(&mut socket).await;
            return;
        }
        let (etag, cut) = mode.plan(index);
        if header_value("if-match:").is_some_and(|wanted| wanted != etag) {
            let refused = "HTTP/1.1 412 Precondition Failed\r\ncontent-length: 0\r\n\r\n";
            if socket.write_all(refused.as_bytes()).await.is_err() {
                return;
            }
            continue;
        }
        let ignore_range = matches!(mode, Mode::IgnoreRangeAfter(_)) && index > 0;
        let range = header_value("range: bytes=")
            .filter(|_| !ignore_range)
            .and_then(|spec| {
                let (a, b) = spec.split_once('-')?;
                if a.is_empty() {
                    let suffix: u64 = b.parse().ok()?;
                    return Some((size.saturating_sub(suffix), size - 1));
                }
                let a: u64 = a.parse().ok()?;
                let b: u64 = if b.is_empty() {
                    size - 1
                } else {
                    b.parse().ok()?
                };
                Some((a, b.min(size - 1)))
            });
        let (start, last) = range.unwrap_or((0, size - 1));
        let length = last + 1 - start;
        let status = if range.is_some() {
            format!("206 Partial Content\r\ncontent-range: bytes {start}-{last}/{size}")
        } else {
            "200 OK".to_string()
        };
        let header = format!(
            "HTTP/1.1 {status}\r\ncontent-length: {length}\r\netag: {etag}\r\n\
             last-modified: Thu, 01 Jan 2015 00:00:00 GMT\r\naccept-ranges: bytes\r\n\r\n"
        );
        if socket.write_all(header.as_bytes()).await.is_err() {
            return;
        }
        let mut sent = 0u64;
        let mut paused = false;
        let mut chunk = vec![0u8; 64 * 1024];
        while sent < length {
            let stop = match cut {
                Cut::Stall(at) | Cut::Drop(at) => Some(at),
                Cut::Pause(at, _) if !paused => Some(at),
                _ => None,
            };
            if stop.is_some_and(|at| sent >= at) {
                match cut {
                    Cut::Stall(_) => {
                        until_closed(&mut socket).await;
                        return;
                    }
                    Cut::Drop(_) => return,
                    Cut::Pause(_, pause) => {
                        tokio::time::sleep(pause).await;
                        paused = true;
                        continue;
                    }
                    Cut::None => {}
                }
            }
            let n = (length - sent).min(chunk.len() as u64);
            let n = stop.map_or(n, |at| n.min(at - sent));
            for (k, byte) in chunk[..n as usize].iter_mut().enumerate() {
                *byte = pattern(start + sent + k as u64);
            }
            if socket.write_all(&chunk[..n as usize]).await.is_err() {
                stats.abandoned.fetch_add(1, Ordering::SeqCst);
                return;
            }
            sent += n;
            stats.written.fetch_add(n, Ordering::SeqCst);
        }
    }
}

/// Read `body` no faster than `rate` bytes per second, checking every byte
/// against the pattern from `offset`. Returns the bytes read, or the error
/// that ended the body with the bytes read before it.
async fn drain<S, B, E>(
    body: S,
    offset: u64,
    rate: u64,
    consumed: Option<&AtomicU64>,
) -> (u64, Option<String>)
where
    S: Stream<Item = Result<B, E>>,
    B: AsRef<[u8]>,
    E: std::fmt::Display,
{
    let mut body = std::pin::pin!(body);
    let started = Instant::now();
    let mut got = 0u64;
    while let Some(chunk) = body.next().await {
        let chunk = match chunk {
            Ok(chunk) => chunk,
            Err(error) => return (got, Some(error.to_string())),
        };
        for (k, byte) in chunk.as_ref().iter().enumerate() {
            let at = offset + got + k as u64;
            assert_eq!(*byte, pattern(at), "byte {at} differs");
        }
        got += chunk.as_ref().len() as u64;
        if let Some(consumed) = consumed {
            consumed.fetch_add(chunk.as_ref().len() as u64, Ordering::SeqCst);
        }
        let due = Duration::from_secs_f64(got as f64 / rate as f64);
        if let Some(wait) = due.checked_sub(started.elapsed()) {
            tokio::time::sleep(wait).await;
        }
    }
    (got, None)
}

/// The fleet bucket exactly as a node opens it, against the stand-in.
fn fleet_bucket(addr: SocketAddr) -> Bucket {
    Bucket::open(
        "s3://fleet",
        Some(&format!("http://{addr}")),
        "us-east-1",
        Some(StaticCredentials {
            access_key_id: "test".to_string(),
            secret_access_key: "test".to_string(),
            session_token: None,
        }),
        None,
    )
    .unwrap()
}

/// A store with this transport and a short idle bound, so stall tests take
/// seconds; `max_retries` as given.
fn idle_store(addr: SocketAddr, idle: Duration, max_retries: usize) -> Arc<dyn ObjectStore> {
    Arc::new(
        AmazonS3Builder::new()
            .with_bucket_name("fleet")
            .with_region("us-east-1")
            .with_endpoint(format!("http://{addr}"))
            .with_virtual_hosted_style_request(false)
            .with_access_key_id("test")
            .with_secret_access_key("test")
            .with_retry(RetryConfig {
                max_retries,
                retry_timeout: Duration::from_secs(30),
                ..RetryConfig::default()
            })
            .with_client_options(
                ClientOptions::new()
                    .with_timeout(Duration::from_secs(15))
                    .with_connect_timeout(Duration::from_secs(3))
                    .with_allow_http(true),
            )
            .with_http_connector(IdleTimeoutConnector { idle })
            .build()
            .unwrap(),
    )
}

async fn streamed(bucket: &Bucket, key: &str, range: BlobRange) -> crate::bucket::Blob {
    match bucket
        .get_blob_streamed(key, range, &BlobConditions::default())
        .await
        .unwrap()
    {
        BlobRead::Hit(blob) => blob,
        _ => panic!("expected a hit"),
    }
}

#[test]
fn the_production_idle_bound_is_the_old_per_request_bound() {
    assert_eq!(STREAM_IDLE_TIMEOUT, Duration::from_secs(15));
}

/// The reported bug, at the size and pace that cut it: 64 MiB at 1 MiB/s
/// takes 64 s, four times the old 15-s total. It must arrive whole, in one
/// request (no hidden re-reads), byte for byte.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_slow_reader_gets_64_mib_byte_exact() {
    let fake = fake_s3(64 * MIB, Mode::Serve).await;
    let bucket = fleet_bucket(fake.addr);
    let started = Instant::now();
    let blob = streamed(&bucket, "big", BlobRange::Whole).await;
    let (got, error) = drain(blob.body, 0, MIB, None).await;
    let secs = started.elapsed().as_secs_f64();
    eprintln!(
        "slow reader: {got} bytes in {secs:.1} s, error {error:?}, requests {}",
        fake.stats.requests.load(Ordering::SeqCst)
    );
    assert_eq!(error, None);
    assert_eq!(got, 64 * MIB);
    assert!(secs >= 60.0, "the reader set the pace: {secs} s");
    assert_eq!(fake.stats.requests.load(Ordering::SeqCst), 1);
}

/// The same read through the bounded fleet client (`Bucket::get_blob`, every
/// node-internal read) is still cut: this is the behaviour the patch leaves
/// alone for everything but the R2 binding, and the proof that the test
/// above would catch a regression.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_bounded_client_still_cuts_a_slow_reader() {
    let fake = fake_s3(64 * MIB, Mode::Serve).await;
    let bucket = fleet_bucket(fake.addr);
    let started = Instant::now();
    let BlobRead::Hit(blob) = bucket
        .get_blob("big", BlobRange::Whole, &BlobConditions::default())
        .await
        .unwrap()
    else {
        panic!("expected a hit");
    };
    let (got, error) = drain(blob.body, 0, MIB, None).await;
    let secs = started.elapsed().as_secs_f64();
    eprintln!("bounded client: {got} bytes in {secs:.1} s, error {error:?}");
    assert!(
        error.is_some(),
        "the 15-s total bound no longer applies to get_blob"
    );
    assert!(got < 64 * MIB);
}

/// A ranged read is the same path: 6 MiB from an odd offset at 300 KiB/s
/// takes 20 s, past the old bound, and arrives whole.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_slow_ranged_read_arrives_whole() {
    let fake = fake_s3(16 * MIB, Mode::Serve).await;
    let bucket = fleet_bucket(fake.addr);
    let offset = 3 * MIB + 7;
    let blob = streamed(
        &bucket,
        "big",
        BlobRange::Bounded {
            offset,
            length: 6 * MIB,
        },
    )
    .await;
    assert_eq!(blob.range, (offset, 6 * MIB));
    let (got, error) = drain(blob.body, offset, 300 * 1024, None).await;
    assert_eq!(error, None);
    assert_eq!(got, 6 * MIB);
}

/// A stalled upstream still fails, with the production bound: the body
/// stops after 1 MiB, past the streaming store's 10-s body-retry window, so
/// the resume layer tries five times (each stalls 15 s) and the reader gets
/// an error naming the stall, not a silent short body.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stalled_body_aborts_with_the_production_bound() {
    let fake = fake_s3(8 * MIB, Mode::StallAfter(MIB)).await;
    let bucket = fleet_bucket(fake.addr);
    let started = Instant::now();
    let blob = streamed(&bucket, "big", BlobRange::Whole).await;
    let (got, error) = drain(blob.body, 0, u64::MAX / 4, None).await;
    let secs = started.elapsed().as_secs_f64();
    eprintln!(
        "stalled (15 s): {got} bytes, {secs:.1} s, {error:?}, requests {}",
        fake.stats.requests.load(Ordering::SeqCst)
    );
    let error = error.expect("a stall must fail the body");
    assert!(error.contains("no body bytes for 15 s"), "{error}");
    assert!(error.contains("after 5 resumes"), "{error}");
    assert_eq!(got, MIB);
    assert_eq!(fake.stats.requests.load(Ordering::SeqCst), 6);
    // Six 15-s stalls and the backoffs (0, 0.5, 1, 2, 2 s).
    assert!((90.0..130.0).contains(&secs), "{secs}");
}

/// The same with a 1-s bound and two retries, to pin the retry behaviour:
/// three requests (the read and two retries of the rest), each stall ~1 s.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stalled_body_is_retried_then_fails() {
    let fake = fake_s3(8 * MIB, Mode::StallAfter(2 * MIB)).await;
    let store = idle_store(fake.addr, Duration::from_secs(1), 2);
    let started = Instant::now();
    let result = store
        .get_opts(&Path::from("big"), GetOptions::default())
        .await
        .unwrap();
    let (got, error) = drain(result.into_stream(), 0, u64::MAX / 4, None).await;
    let secs = started.elapsed().as_secs_f64();
    let error = error.expect("a stall must fail the body");
    assert!(error.contains("no body bytes for 1 s"), "{error}");
    assert_eq!(got, 2 * MIB);
    assert_eq!(fake.stats.requests.load(Ordering::SeqCst), 3);
    assert!(secs < 15.0, "{secs}");
}

/// No response at all within the bound is a stall too.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn no_response_headers_is_a_stall() {
    let fake = fake_s3(MIB, Mode::NoHeaders).await;
    let store = idle_store(fake.addr, Duration::from_secs(1), 0);
    let started = Instant::now();
    let error = store
        .get_opts(&Path::from("big"), GetOptions::default())
        .await
        .err()
        .expect("no headers must fail");
    let secs = started.elapsed().as_secs_f64();
    assert!(
        format!("{error:?}").contains("no response headers for 1 s"),
        "{error:?}"
    );
    assert!((1.0..5.0).contains(&secs), "{secs}");
}

/// A reader that is merely slow is never mistaken for a stall: it pauses
/// 3 s (three idle bounds) between chunks of a 2-MiB body.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_reader_that_pauses_longer_than_the_bound_is_not_a_stall() {
    let fake = fake_s3(2 * MIB, Mode::Serve).await;
    let store = idle_store(fake.addr, Duration::from_secs(1), 0);
    let result = store
        .get_opts(&Path::from("big"), GetOptions::default())
        .await
        .unwrap();
    let mut body = result.into_stream();
    let mut got = 0u64;
    let mut pauses = 0;
    while let Some(chunk) = body.next().await {
        let chunk = chunk.expect("a paused reader must not see a stall");
        got += chunk.len() as u64;
        if pauses < 3 {
            tokio::time::sleep(Duration::from_secs(3)).await;
            pauses += 1;
        }
    }
    assert_eq!(got, 2 * MIB);
}

/// Twenty slow readers at once: the bodies stream rather than buffer. What
/// the stand-in has written beyond what the readers consumed stays a small
/// fraction of the 20 x 32 MiB in flight, and so does the process RSS.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn twenty_slow_readers_stream_and_do_not_buffer() {
    let fake = fake_s3(32 * MIB, Mode::Serve).await;
    let bucket = Arc::new(fleet_bucket(fake.addr));
    let consumed = Arc::new(AtomicU64::new(0));
    let rss_before = crate::memory::resident_bytes();
    let mut readers = Vec::new();
    for _ in 0..20 {
        let bucket = bucket.clone();
        let consumed = consumed.clone();
        readers.push(tokio::spawn(async move {
            let blob = streamed(&bucket, "big", BlobRange::Whole).await;
            drain(blob.body, 0, 2 * MIB, Some(&consumed)).await
        }));
    }
    let watch = {
        let stats = fake.stats.clone();
        let consumed = consumed.clone();
        tokio::spawn(async move {
            let (mut ahead, mut rss, mut open) = (0u64, 0u64, 0i64);
            loop {
                tokio::time::sleep(Duration::from_millis(200)).await;
                let written = stats.written.load(Ordering::SeqCst);
                ahead = ahead.max(written.saturating_sub(consumed.load(Ordering::SeqCst)));
                rss = rss.max(crate::memory::resident_bytes());
                open = open.max(stats.open.load(Ordering::SeqCst));
                if written >= 20 * 32 * MIB {
                    return (ahead, rss, open);
                }
            }
        })
    };
    for reader in readers {
        let (got, error) = reader.await.unwrap();
        assert_eq!(error, None);
        assert_eq!(got, 32 * MIB);
    }
    let (ahead, rss_peak, open) = watch.await.unwrap();
    eprintln!(
        "20 readers: written ahead of the readers at most {} MiB, RSS {} -> peak {} MiB, connections at most {open}",
        ahead / MIB,
        rss_before / MIB,
        rss_peak / MIB
    );
    assert!(ahead < 160 * MIB, "ahead {} MiB of 640", ahead / MIB);
    assert!(rss_peak.saturating_sub(rss_before) < 160 * MIB);
    assert!(open <= 20, "{open}");
}

/// A reader that drops the body mid-way closes its connection: the stand-in
/// sees the write fail within seconds, and no connection stays open.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_dropped_body_frees_the_upstream_connection() {
    let fake = fake_s3(64 * MIB, Mode::Serve).await;
    let bucket = fleet_bucket(fake.addr);
    let blob = streamed(&bucket, "big", BlobRange::Whole).await;
    let mut body = blob.body;
    let mut got = 0u64;
    while got < 4 * MIB {
        got += body.next().await.unwrap().unwrap().len() as u64;
    }
    drop(body);
    let started = Instant::now();
    while fake.stats.open.load(Ordering::SeqCst) > 0 && started.elapsed() < Duration::from_secs(10)
    {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    eprintln!(
        "dropped reader: connection closed after {:.2} s, abandoned {}, written {} MiB",
        started.elapsed().as_secs_f64(),
        fake.stats.abandoned.load(Ordering::SeqCst),
        fake.stats.written.load(Ordering::SeqCst) / MIB
    );
    assert_eq!(fake.stats.open.load(Ordering::SeqCst), 0);
    assert_eq!(fake.stats.abandoned.load(Ordering::SeqCst), 1);
    assert!(fake.stats.written.load(Ordering::SeqCst) < 32 * MIB);
}

/// A body that ends exactly at its length after pauses: no spurious error at
/// end of stream, and an empty object is fine.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tiny_and_ranged_tail_reads_are_unchanged() {
    let fake = fake_s3(1, Mode::Serve).await;
    let store = idle_store(fake.addr, Duration::from_secs(1), 0);
    let result = store
        .get_opts(
            &Path::from("one"),
            GetOptions {
                range: Some(GetRange::Suffix(1)),
                ..GetOptions::default()
            },
        )
        .await
        .unwrap();
    let (got, error) = drain(result.into_stream(), 0, MIB, None).await;
    assert_eq!((got, error), (1, None));
}

// ---- resume (2026-11-03, the media rig's 20 x 300 KB/s cuts) -----------------

fn resumable(
    store: Arc<dyn ObjectStore>,
    first: object_store::GetResult,
) -> futures_util::stream::BoxStream<'static, Result<Vec<u8>, String>> {
    let etag = first.meta.e_tag.clone().unwrap();
    let range = first.range.clone();
    super::resuming(
        first.into_stream(),
        super::Resume {
            store,
            path: Path::from("big"),
            etag,
            next: range.start,
            end: range.end,
            label: "read body big".to_string(),
        },
    )
}

/// object_store without its own retries, so every resume here is ours.
fn no_retry_store(addr: SocketAddr, idle: Duration) -> Arc<dyn ObjectStore> {
    idle_store(addr, idle, 0)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_dropped_connection_resumes_byte_exact() {
    let fake = fake_s3(8 * MIB, Mode::DropEvery(3 * MIB)).await;
    let store = no_retry_store(fake.addr, Duration::from_secs(1));
    let first = store
        .get_opts(&Path::from("big"), GetOptions::default())
        .await
        .unwrap();
    let (got, error) = drain(resumable(store, first), 0, u64::MAX / 4, None).await;
    assert_eq!((got, error), (8 * MIB, None));
    let heads = fake.stats.heads.lock().unwrap().clone();
    assert_eq!(heads.len(), 3);
    assert_eq!(heads[0], (None, None));
    assert_eq!(
        heads[1],
        (
            Some(format!("bytes={}-{}", 3 * MIB, 8 * MIB - 1)),
            Some("\"etag-1\"".to_string())
        )
    );
    assert_eq!(
        heads[2],
        (
            Some(format!("bytes={}-{}", 6 * MIB, 8 * MIB - 1)),
            Some("\"etag-1\"".to_string())
        )
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_long_read_survives_many_drops_that_make_progress() {
    // A drop every 2 MiB of a 32 MiB object: 15 resumes, more than the five
    // in a row allowed without progress, and each one moves 2 MiB.
    let fake = fake_s3(32 * MIB, Mode::DropEvery(2 * MIB)).await;
    let store = no_retry_store(fake.addr, Duration::from_secs(1));
    let first = store
        .get_opts(&Path::from("big"), GetOptions::default())
        .await
        .unwrap();
    let (got, error) = drain(resumable(store, first), 0, u64::MAX / 4, None).await;
    assert_eq!((got, error), (32 * MIB, None));
    assert_eq!(fake.stats.requests.load(Ordering::SeqCst), 16);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn resumes_that_make_no_progress_give_up() {
    // 2 MiB, then every resume drops after 100 KiB: five resumes, then the error.
    let fake = fake_s3(8 * MIB, Mode::DropThenDrop(2 * MIB, 100 * 1024)).await;
    let store = no_retry_store(fake.addr, Duration::from_secs(1));
    let first = store
        .get_opts(&Path::from("big"), GetOptions::default())
        .await
        .unwrap();
    let (got, error) = drain(resumable(store, first), 0, u64::MAX / 4, None).await;
    let error = error.expect("must give up");
    assert!(error.contains("after 5 resumes"), "{error}");
    assert_eq!(got, 2 * MIB + 5 * 100 * 1024);
    assert_eq!(fake.stats.requests.load(Ordering::SeqCst), 6);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_replaced_object_fails_cleanly() {
    let fake = fake_s3(8 * MIB, Mode::ReplacedAfter(3 * MIB)).await;
    let store = no_retry_store(fake.addr, Duration::from_secs(1));
    let first = store
        .get_opts(&Path::from("big"), GetOptions::default())
        .await
        .unwrap();
    let (got, error) = drain(resumable(store, first), 0, u64::MAX / 4, None).await;
    let error = error.expect("a replaced object must fail the read");
    assert!(
        error.contains("the object changed while it was read"),
        "{error}"
    );
    // Only the first version's bytes, never the second's.
    assert_eq!(got, 3 * MIB);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_true_stall_ends_after_the_resumes() {
    let fake = fake_s3(8 * MIB, Mode::StallAfter(MIB)).await;
    let store = no_retry_store(fake.addr, Duration::from_secs(1));
    let started = Instant::now();
    let first = store
        .get_opts(&Path::from("big"), GetOptions::default())
        .await
        .unwrap();
    let (got, error) = drain(resumable(store, first), 0, u64::MAX / 4, None).await;
    let secs = started.elapsed().as_secs_f64();
    let error = error.expect("a stall must fail the read");
    assert!(
        error.contains("no body bytes for 1 s") && error.contains("after 5 resumes"),
        "{error}"
    );
    assert_eq!(got, MIB);
    assert_eq!(fake.stats.requests.load(Ordering::SeqCst), 6);
    // Six 1-s stalls and the backoffs (0, 0.5, 1, 2, 2 s).
    assert!((10.0..20.0).contains(&secs), "{secs}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_reader_that_walks_away_after_an_empty_poll_is_not_a_stall() {
    // The upstream goes silent for 5.5 s after 1 MiB. The reader polls once
    // into the silence (that arms the 1-s timer), walks away for 5 s without
    // polling, then reads on: the timer must start over, not fire.
    let fake = fake_s3(4 * MIB, Mode::PauseAfter(MIB, Duration::from_millis(5500))).await;
    let store = no_retry_store(fake.addr, Duration::from_secs(1));
    let first = store
        .get_opts(&Path::from("big"), GetOptions::default())
        .await
        .unwrap();
    let mut body = resumable(store, first);
    let mut got = 0u64;
    while got < MIB {
        got += body.next().await.unwrap().unwrap().len() as u64;
    }
    tokio::time::sleep(Duration::from_millis(200)).await;
    let empty = futures_util::poll!(body.next());
    assert!(empty.is_pending(), "expected the silence");
    tokio::time::sleep(Duration::from_secs(5)).await;
    let (rest, error) = drain(body, got, u64::MAX / 4, None).await;
    assert_eq!(error, None);
    assert_eq!(got + rest, 4 * MIB);
    assert_eq!(
        fake.stats.requests.load(Ordering::SeqCst),
        1,
        "no resume was needed"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_production_read_resumes_after_object_stores_window() {
    // Through the fleet bucket as a node opens it: drops at 20 s and 40 s of
    // a 1 MiB/s read are past the streaming store's 10-s body-retry window,
    // so the resume layer takes both; byte-exact at the end.
    let fake = fake_s3(48 * MIB, Mode::DropEvery(20 * MIB)).await;
    let bucket = fleet_bucket(fake.addr);
    let blob = streamed(&bucket, "big", BlobRange::Whole).await;
    let (got, error) = drain(blob.body, 0, MIB, None).await;
    eprintln!(
        "production resume: {got} bytes, error {error:?}, requests {}",
        fake.stats.requests.load(Ordering::SeqCst)
    );
    assert_eq!((got, error), (48 * MIB, None));
    assert_eq!(fake.stats.requests.load(Ordering::SeqCst), 3);
}

// ---- re-review V3 L1: a retry that ignores Range ------------------------------

/// The reviewer's proxy case: the first GET of a 32 MiB object is cut at
/// 4 MiB; every later answer ignores Range and sends the whole object with
/// 200. object_store's own body retry (inside its window) and every resume
/// must refuse that; the reader gets 4 MiB and an error, never 36 MiB
/// ending cleanly.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_retry_that_ignores_range_is_refused_not_spliced() {
    let fake = fake_s3(32 * MIB, Mode::IgnoreRangeAfter(4 * MIB)).await;
    let bucket = fleet_bucket(fake.addr);
    let blob = streamed(&bucket, "big", BlobRange::Whole).await;
    let (got, error) = drain(blob.body, 0, u64::MAX / 4, None).await;
    eprintln!(
        "ignored range: {got} bytes, {error:?}, requests {}",
        fake.stats.requests.load(Ordering::SeqCst)
    );
    let error = error.expect("a range-ignoring retry must fail the read");
    assert!(error.contains("asked for bytes from 4194304"), "{error}");
    assert_eq!(got, 4 * MIB);
}

/// Whatever answers, the body never passes the end of its range.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_body_that_runs_past_its_range_fails() {
    let store = idle_store("127.0.0.1:9".parse().unwrap(), Duration::from_secs(1), 0);
    let chunks: Vec<object_store::Result<bytes::Bytes>> = vec![
        Ok(bytes::Bytes::from(vec![1u8; 10])),
        Ok(bytes::Bytes::from(vec![2u8; 10])),
    ];
    let body = super::resuming(
        futures_util::stream::iter(chunks).boxed(),
        super::Resume {
            store,
            path: Path::from("big"),
            etag: "\"etag-1\"".to_string(),
            next: 100,
            end: 115,
            label: "read body big".to_string(),
        },
    );
    let items: Vec<Result<Vec<u8>, String>> = body.collect().await;
    assert_eq!(items.len(), 2);
    assert_eq!(items[0].as_ref().unwrap().len(), 10);
    let error = items[1].as_ref().unwrap_err();
    assert!(
        error.contains("ran past its range (byte 110 + 10 > 115)"),
        "{error}"
    );
}

// ---- a remote bucket ---------------------------------------------------------
//
// Handover 0004 T2. Patch 4 first streamed a remote bucket's reads through its
// bounded client (reqwest's per-read timeout, object_store's 30-s retry
// window): the resume layer applied, this module's transport did not. These
// run through a remote bucket opened as r2_store opens one (the production
// ClientPair, over plain http). Three tell the two transports apart (the
// Range-ignoring retry, the walk-away, the stall's error: each FAILS on the
// pre-T2 wiring); the slow reader and the drops pin what both share; the last
// pins the bounded client under every other op (T6 review 3a). Over TLS:
// r2_store's r2_remote_tls_tests.

fn remote_bucket(addr: SocketAddr, idle: Duration) -> Bucket {
    crate::r2_store::open_remote_plain_for_test(&format!("http://{addr}"), idle)
}

/// The headline: a slow reader gets a large object from a Worker's own
/// bucket whole, in one request, with the production bound.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_remote_bucket_gives_a_slow_reader_the_whole_object() {
    let fake = fake_s3(16 * MIB, Mode::Serve).await;
    let bucket = remote_bucket(fake.addr, STREAM_IDLE_TIMEOUT);
    let started = Instant::now();
    let blob = streamed(&bucket, "big", BlobRange::Whole).await;
    let (got, error) = drain(blob.body, 0, MIB, None).await;
    let secs = started.elapsed().as_secs_f64();
    assert_eq!((got, error), (16 * MIB, None));
    assert!(secs >= 15.0, "the reader set the pace: {secs} s");
    assert_eq!(fake.stats.requests.load(Ordering::SeqCst), 1);
}

/// V3 L1 through a remote bucket: a retry or resume answered with the whole
/// object (Range ignored) is refused, never spliced in at the wrong offset.
/// The bounded transport spliced it (the byte check in `drain` fails).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_remote_bucket_refuses_a_retry_that_ignores_range() {
    let fake = fake_s3(32 * MIB, Mode::IgnoreRangeAfter(4 * MIB)).await;
    let bucket = remote_bucket(fake.addr, STREAM_IDLE_TIMEOUT);
    let blob = streamed(&bucket, "big", BlobRange::Whole).await;
    let (got, error) = drain(blob.body, 0, u64::MAX / 4, None).await;
    let error = error.expect("a range-ignoring retry must fail the read");
    assert!(error.contains("asked for bytes from 4194304"), "{error}");
    assert_eq!(got, 4 * MIB);
}

/// The wake slack through a remote bucket: a reader that polls into the
/// upstream's silence, walks away for longer than the bound and comes back
/// is not a stall. The bounded transport's timer fired and forced a resume.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_remote_bucket_reader_that_walks_away_is_not_a_stall() {
    let fake = fake_s3(4 * MIB, Mode::PauseAfter(MIB, Duration::from_millis(5500))).await;
    let bucket = remote_bucket(fake.addr, Duration::from_secs(1));
    let mut body = streamed(&bucket, "big", BlobRange::Whole).await.body;
    let mut got = 0u64;
    while got < MIB {
        got += body.next().await.unwrap().unwrap().len() as u64;
    }
    tokio::time::sleep(Duration::from_millis(200)).await;
    let empty = futures_util::poll!(body.next());
    assert!(empty.is_pending(), "expected the silence");
    tokio::time::sleep(Duration::from_secs(5)).await;
    let (rest, error) = drain(body, got, u64::MAX / 4, None).await;
    assert_eq!(error, None);
    assert_eq!(got + rest, 4 * MIB);
    assert_eq!(
        fake.stats.requests.load(Ordering::SeqCst),
        1,
        "no resume was needed"
    );
}

/// A true stall of a Worker's own bucket still ends the read, after the
/// resumes, with this module's stall error (not a short body).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_remote_bucket_stall_ends_after_the_resumes() {
    let fake = fake_s3(8 * MIB, Mode::StallAfter(MIB)).await;
    let bucket = remote_bucket(fake.addr, Duration::from_secs(1));
    let started = Instant::now();
    let blob = streamed(&bucket, "big", BlobRange::Whole).await;
    let (got, error) = drain(blob.body, 0, u64::MAX / 4, None).await;
    let secs = started.elapsed().as_secs_f64();
    let error = error.expect("a stall must fail the read");
    assert!(error.contains("no body bytes for 1 s"), "{error}");
    assert!(error.contains("after 5 resumes"), "{error}");
    assert_eq!(got, MIB);
    assert!(secs < 90.0, "{secs}");
}

/// Dropped connections of a Worker's own bucket are resumed, byte-exact.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_remote_bucket_resumes_dropped_connections_byte_exact() {
    let fake = fake_s3(24 * MIB, Mode::DropEvery(5 * MIB)).await;
    let bucket = remote_bucket(fake.addr, Duration::from_secs(1));
    let blob = streamed(&bucket, "big", BlobRange::Whole).await;
    let (got, error) = drain(blob.body, 0, 4 * MIB, None).await;
    assert_eq!((got, error), (24 * MIB, None));
    assert!(fake.stats.requests.load(Ordering::SeqCst) >= 5);
}

/// Every other op of a remote bucket goes through its BOUNDED client, whose
/// per-read limit (1 s in tests) ends a request that is never answered. With
/// the two clients swapped (T6 review 3a) a head would hang on forever.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_remote_bucket_bounds_its_other_ops() {
    let fake = fake_s3(MIB, Mode::NoHeaders).await;
    let bucket = remote_bucket(fake.addr, Duration::from_secs(1));
    let started = Instant::now();
    let head = tokio::time::timeout(Duration::from_secs(30), bucket.head_blob("big"))
        .await
        .expect("a head with no answer must end, not hang");
    assert!(head.is_err(), "a head with no answer must fail");
    assert!(
        started.elapsed() < Duration::from_secs(20),
        "{:?}",
        started.elapsed()
    );
}
