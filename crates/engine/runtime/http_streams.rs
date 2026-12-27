// Lines that end in "SHIELD" are new or changed by Reactive Technologies LLC,
// Copyright 2026. What is new in them is under the PolyForm Shield License 1.0.0
// only: see LICENSE at the top of the repository. The other lines stay under the
// licenses that NOTICE and THIRD-PARTY-NOTICES.txt name.

use crate::asyncrt;
use crate::engine_api::HttpChunkStream;
use crate::engine_api::HttpResponse;
use crate::engine_api::HttpResponseWebSocket;
use crate::engine_api::RequestBody;
use crate::holder::Holder; // SHIELD
use anyhow::Result;
use futures_util::StreamExt as _;
use std::cell::Cell; // SHIELD
use std::collections::HashMap;
use std::collections::VecDeque;
use std::pin::Pin;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::AtomicU8;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::Weak;

static NEXT_HTTP_STREAM_ID: AtomicU64 = AtomicU64::new(1);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)] // SHIELD
pub struct BodyRef(u64); // SHIELD

impl BodyRef { // SHIELD
    fn next() -> Self { // SHIELD
        Self(NEXT_HTTP_STREAM_ID.fetch_add(1, Ordering::Relaxed)) // SHIELD
    } // SHIELD

    pub(crate) fn number(self) -> u64 { // SHIELD
        self.0
    }
}

impl std::fmt::Display for BodyRef { // SHIELD
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(formatter) // SHIELD
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum BodyEnd { // SHIELD
    Read, // SHIELD
    Write, // SHIELD
    GiveUp, // SHIELD
} // SHIELD

const GIVEN_UP: &str = "the body was given up before its end"; // SHIELD

pub(crate) const HTTP_STREAM_DONE: &str = "__cellobjects_http_stream_end__";
const REMEMBERED_UNREAD: usize = 4096; // SHIELD
pub(crate) const HTTP_STREAM_REGISTRATION_CLOSED: &str = "the HTTP stream service is closed";
pub(crate) const HTTP_TEE_BRANCH_CAPACITY: usize = 16;
const RESPONSE_STREAM_CONSUMER_CANCELED: &str = "response stream consumer canceled";
const RESPONSE_STREAM_CLOSE_IN_PROGRESS: &str = "response stream close is already in progress";
pub(crate) enum HttpStreamSource {
    Receiver(tokio::sync::mpsc::Receiver<Result<Vec<u8>, String>>),
    Stream(HttpChunkStream),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
pub(crate) enum HttpStreamTerminationReason {
    Live = 0,
    Finished = 1,
    Cancelled = 2,
    Expired = 3,
    LeftUnread = 4, // SHIELD
} // SHIELD

fn unread_deadline_ms(now_ms: u64) -> u64 { // SHIELD
    now_ms.saturating_add(crate::engine_api::worker_not_reading().as_millis() as u64) // SHIELD
} // SHIELD

thread_local! {
    static DROPPING_UNREAD: Cell<bool> = const { Cell::new(false) }; // SHIELD
} // SHIELD

pub fn dropping_unread() -> bool { // SHIELD
    DROPPING_UNREAD.get() // SHIELD
} // SHIELD

fn drop_source<T>(source: T, reason: HttpStreamTerminationReason) { // SHIELD
    struct Reset(bool); // SHIELD
    impl Drop for Reset {
        fn drop(&mut self) {
            DROPPING_UNREAD.set(self.0); // SHIELD
        } // SHIELD
    } // SHIELD
    let unread = reason == HttpStreamTerminationReason::Expired; // SHIELD
    let _reset = Reset(DROPPING_UNREAD.replace(unread)); // SHIELD
    drop(source); // SHIELD
}

impl HttpStreamTerminationReason {
    fn from_u8(value: u8) -> Self {
        match value {
            0 => Self::Live,
            1 => Self::Finished,
            2 => Self::Cancelled,
            3 => Self::Expired,
            4 => Self::LeftUnread, // SHIELD
            _ => unreachable!("invalid HTTP stream termination reason {value}"),
        }
    }
}

pub(crate) struct HttpStreamTermination {
    reason: AtomicU8,
    waiter: futures_util::task::AtomicWaker,
}

impl HttpStreamTermination {
    fn new() -> Self {
        Self {
            reason: AtomicU8::new(HttpStreamTerminationReason::Live as u8),
            waiter: futures_util::task::AtomicWaker::new(),
        }
    }

    pub(crate) fn reason(&self) -> HttpStreamTerminationReason {
        HttpStreamTerminationReason::from_u8(self.reason.load(Ordering::Acquire))
    }

    fn commit(&self, reason: HttpStreamTerminationReason) {
        let _ = self.reason.compare_exchange(
            HttpStreamTerminationReason::Live as u8,
            reason as u8,
            Ordering::AcqRel,
            Ordering::Acquire,
        );
    }

    pub(crate) fn poll_reason(
        &self,
        context: &mut std::task::Context<'_>,
    ) -> std::task::Poll<HttpStreamTerminationReason> {
        let reason = self.reason();
        if reason != HttpStreamTerminationReason::Live {
            return std::task::Poll::Ready(reason);
        }
        self.waiter.register(context.waker());
        let reason = self.reason();
        if reason == HttpStreamTerminationReason::Live {
            std::task::Poll::Pending
        } else {
            std::task::Poll::Ready(reason)
        }
    }

    fn take_waiter(&self) -> Option<std::task::Waker> {
        self.waiter.take()
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum HttpSourceLeaseMode {
    Pull,
    Transfer,
}

enum HttpStreamSourceSlot {
    Available(HttpStreamSource),
    Leased {
        token: u64,
        mode: HttpSourceLeaseMode,
    },
}

pub(crate) struct HttpStreamEntry {
    generation: u64,
    deadline_ms: u64,
    source: HttpStreamSourceSlot,
    pub(crate) termination: Arc<HttpStreamTermination>,
    owners: usize,
    active_writes: usize,
    active_closes: usize,
    closing: bool,
    holds: usize, // SHIELD
    reader: Holder, // SHIELD
    writer: Holder, // SHIELD
}

pub(crate) struct ResponseStreamWriter {
    writer: tokio::sync::mpsc::Sender<Result<Vec<u8>, String>>,
    finished: tokio::sync::watch::Sender<bool>,
}

impl HttpStreamEntry {
    pub(crate) fn new(
        generation: u64,
        deadline_ms: u64,
        source: HttpStreamSource,
        reader: Holder, // SHIELD
        writer: Holder, // SHIELD
    ) -> Self {
        Self {
            generation,
            deadline_ms,
            source: HttpStreamSourceSlot::Available(source),
            termination: Arc::new(HttpStreamTermination::new()),
            owners: 0,
            active_writes: 0,
            active_closes: 0,
            closing: false,
            holds: 0,
            reader,
            writer,
        }
    }

    fn is_expiry_eligible(&self) -> bool {
        matches!(self.source, HttpStreamSourceSlot::Available(_))
            && self.owners == 0
            && self.active_writes == 0
            && self.active_closes == 0
            && self.holds == 0 // SHIELD
    }

    fn is_due(&self, now_ms: u64) -> bool {
        self.is_expiry_eligible() && now_ms >= self.deadline_ms
    }
}

impl ResponseStreamWriter {
    pub(crate) fn new(
        writer: tokio::sync::mpsc::Sender<Result<Vec<u8>, String>>,
        finished: tokio::sync::watch::Sender<bool>,
    ) -> Self {
        Self { writer, finished }
    }
}

type ResponseStreamCloseWatch = (
    tokio::sync::mpsc::Sender<Result<Vec<u8>, String>>,
    tokio::sync::watch::Receiver<bool>,
);

pub(crate) struct HttpStreamState {
    closed: bool,
    next_generation: u64,
    next_token: u64,
    sweeper_running: bool,
    unread: VecDeque<(BodyRef, Holder, HttpStreamTerminationReason)>, // SHIELD
    pub(crate) sources: HashMap<BodyRef, HttpStreamEntry>, // SHIELD
    pub(crate) response_writers: HashMap<BodyRef, ResponseStreamWriter>, // SHIELD
}

pub(crate) struct HttpStreamService {
    pub(crate) state: std::sync::Mutex<HttpStreamState>,
    sweeper_notify: Arc<tokio::sync::Notify>,
    owner: OnceLock<asyncrt::DomainToken>,
}

struct HttpSweeperOwnerGuard {
    service: Weak<HttpStreamService>,
    armed: bool,
}

impl HttpSweeperOwnerGuard {
    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for HttpSweeperOwnerGuard {
    fn drop(&mut self) {
        if self.armed {
            if let Some(service) = self.service.upgrade() {
                service.owner_lost();
            }
        }
    }
}

#[derive(Default)]
struct HttpStreamDrain {
    sources: Vec<(BodyRef, HttpStreamEntry)>, // SHIELD
    detached_sources: Vec<(BodyRef, HttpStreamSource)>, // SHIELD
    response_writers: Vec<(BodyRef, ResponseStreamWriter)>, // SHIELD
}

impl HttpStreamDrain {
    fn dispose(mut self, propagate_panic: bool) {
        self.sources.sort_unstable_by_key(|(id, _)| *id);
        self.detached_sources.sort_unstable_by_key(|(id, _)| *id);
        self.response_writers.sort_unstable_by_key(|(id, _)| *id);
        let mut first_panic = None;
        for (_, source) in self.sources {
            if let Some(waiter) = source.termination.take_waiter() {
                let wake = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    waiter.wake_by_ref();
                }));
                if wake.is_err() {
                    std::mem::forget(waiter);
                } else {
                    let drop_waiter =
                        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| drop(waiter)));
                    retain_first_http_cleanup_panic(&mut first_panic, drop_waiter);
                }
                retain_first_http_cleanup_panic(&mut first_panic, wake);
            }
            let disposal = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let reason = source.termination.reason(); // SHIELD
                drop_source(source, reason); // SHIELD
            })); // SHIELD
            retain_first_http_cleanup_panic(&mut first_panic, disposal);
        }
        for (_, source) in self.detached_sources {
            let disposal = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| drop(source)));
            retain_first_http_cleanup_panic(&mut first_panic, disposal);
        }
        for (_, writer) in self.response_writers {
            let disposal = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| drop(writer)));
            retain_first_http_cleanup_panic(&mut first_panic, disposal);
        }
        if let Some(payload) = first_panic {
            if propagate_panic {
                std::panic::resume_unwind(payload);
            }
            std::mem::forget(payload);
        }
    }

    fn dispose_propagating(self) {
        self.dispose(true);
    }

    fn dispose_suppressing(self) {
        self.dispose(false);
    }
}

pub(crate) fn retain_first_http_cleanup_panic(
    first: &mut Option<Box<dyn std::any::Any + Send>>,
    result: std::thread::Result<()>,
) {
    if let Err(payload) = result {
        if first.is_none() {
            *first = Some(payload);
        } else {
            std::mem::forget(payload);
        }
    }
}

fn dispose_http_waiter_suppressing(waiter: Option<std::task::Waker>) {
    if let Err(payload) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| drop(waiter))) {
        std::mem::forget(payload);
    }
}

fn run_http_cleanup_from_drop(cleanup: impl FnOnce()) {
    let already_panicking = std::thread::panicking();
    if let Err(payload) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(cleanup)) {
        if already_panicking {
            std::mem::forget(payload);
        } else {
            std::panic::resume_unwind(payload);
        }
    }
}

fn dispose_http_completion(waiter: Option<std::task::Waker>, drain: HttpStreamDrain) {
    let already_panicking = std::thread::panicking();
    let mut first_panic = None;
    retain_first_http_cleanup_panic(
        &mut first_panic,
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| drop(waiter))),
    );
    retain_first_http_cleanup_panic(
        &mut first_panic,
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| drain.dispose_propagating())),
    );
    if let Some(payload) = first_panic {
        if already_panicking {
            std::mem::forget(payload);
        } else {
            std::panic::resume_unwind(payload);
        }
    }
}

impl Default for HttpStreamState {
    fn default() -> Self {
        Self {
            closed: false,
            next_generation: 1,
            next_token: 1,
            sweeper_running: false,
            unread: VecDeque::new(), // SHIELD
            sources: HashMap::new(),
            response_writers: HashMap::new(),
        }
    }
}

impl Default for HttpStreamService {
    fn default() -> Self {
        Self {
            state: std::sync::Mutex::new(HttpStreamState::default()),
            sweeper_notify: Arc::new(tokio::sync::Notify::new()),
            owner: OnceLock::new(),
        }
    }
}

enum HttpSweepWait {
    Deadline(u64),
    Notification,
    Exit,
}

impl HttpStreamService {
    pub(crate) fn bind_domain(&self, owner: asyncrt::DomainToken) {
        if let Err(candidate) = self.owner.set(owner) {
            assert!(
                self.owner
                    .get()
                    .is_some_and(|current| current.same_owner(&candidate)),
                "one HTTP stream service was bound to two execution Domains"
            );
        }
    }

    fn next_sequence(sequence: &mut u64) -> u64 {
        let value = *sequence;
        *sequence = sequence.wrapping_add(1).max(1);
        value
    }

    fn expired_error(stream_id: BodyRef) -> String { // SHIELD
        format!( // SHIELD
            "HTTP stream {stream_id} was given up: nothing read it for {} s", // SHIELD
            crate::engine_api::worker_not_reading().as_secs() // SHIELD
        ) // SHIELD
    } // SHIELD

    fn left_unread_error(stream_id: BodyRef) -> String { // SHIELD
        format!("HTTP stream {stream_id} was given up: the request that got it is over") // SHIELD
    } // SHIELD

    fn unknown_error(stream_id: BodyRef) -> String { // SHIELD
        format!("HTTP stream {stream_id} expired or is not registered")
    }

    pub(crate) fn named(&self, number: u64, by: Holder, end: BodyEnd) -> Result<BodyRef, String> { // SHIELD
        let stream_id = BodyRef(number); // SHIELD
        let state = self.state.lock().unwrap();
        let holds = state // SHIELD
            .sources
            .get(&stream_id)
            .is_some_and(|entry| match end { // SHIELD
                BodyEnd::Read => entry.reader == by, // SHIELD
                BodyEnd::Write => entry.writer == by && state.response_writers.contains_key(&stream_id), // SHIELD
                BodyEnd::GiveUp => { // SHIELD
                    entry.reader.shares_isolate(by) || entry.writer.shares_isolate(by) // SHIELD
                } // SHIELD
            }); // SHIELD
        if holds { // SHIELD
            return Ok(stream_id); // SHIELD
        } // SHIELD
        let own = state.unread.iter().any(|(id, reader, _)| *id == stream_id && *reader == by); // SHIELD
        Err(if own { // SHIELD
            Self::gone_error(&state, stream_id) // SHIELD
        } else { // SHIELD
            Self::unknown_error(stream_id) // SHIELD
        }) // SHIELD
    } // SHIELD

    fn give(&self, stream_id: BodyRef, to: Holder) { // SHIELD
        if let Some(entry) = self.state.lock().unwrap().sources.get_mut(&stream_id) { // SHIELD
            entry.reader = to; // SHIELD
        } // SHIELD
    } // SHIELD

    pub(crate) fn claim_for( // SHIELD
        self: &Arc<Self>,
        stream_id: BodyRef, // SHIELD
        holder: Holder, // SHIELD
    ) -> Option<HttpStreamClaim> { // SHIELD
        let claim = self.claim(stream_id)?; // SHIELD
        self.give(stream_id, holder); // SHIELD
        Some(claim) // SHIELD
    } // SHIELD

    pub(crate) fn hand_on( // SHIELD
        self: &Arc<Self>,
        stream_id: BodyRef, // SHIELD
        claim: Option<HttpStreamClaim>, // SHIELD
    ) -> Result<HttpStreamClaim, String> { // SHIELD
        let claim = claim.or_else(|| self.claim(stream_id)); // SHIELD
        self.give(stream_id, Holder::HOST); // SHIELD
        claim.ok_or_else(|| Self::gone_error(&self.state.lock().unwrap(), stream_id)) // SHIELD
    } // SHIELD

    fn was_given_up_unread(&self, stream_ids: &[BodyRef]) -> bool { // SHIELD
        let state = self.state.lock().unwrap();
        let expired = HttpStreamTerminationReason::Expired; // SHIELD
        state.unread.iter().any(|(id, _, why)| *why == expired && stream_ids.contains(id)) // SHIELD
    } // SHIELD

    fn gone_error(state: &HttpStreamState, stream_id: BodyRef) -> String { // SHIELD
        match state.unread.iter().find(|(id, ..)| *id == stream_id) { // SHIELD
            Some((.., HttpStreamTerminationReason::LeftUnread)) => Self::left_unread_error(stream_id), // SHIELD
            Some(_) => Self::expired_error(stream_id), // SHIELD
            None => Self::unknown_error(stream_id), // SHIELD
        } // SHIELD
    } // SHIELD

    fn termination_result(
        stream_id: BodyRef, // SHIELD
        reason: HttpStreamTerminationReason,
    ) -> Result<Option<Vec<u8>>, String> {
        match reason {
            HttpStreamTerminationReason::Finished => Ok(None), // SHIELD
            HttpStreamTerminationReason::Cancelled => Err(GIVEN_UP.to_string()), // SHIELD
            HttpStreamTerminationReason::Expired => Err(Self::expired_error(stream_id)),
            HttpStreamTerminationReason::LeftUnread => Err(Self::left_unread_error(stream_id)), // SHIELD
            HttpStreamTerminationReason::Live => Err(Self::unknown_error(stream_id)),
        }
    }

    fn remove_locked(
        state: &mut HttpStreamState,
        stream_id: BodyRef, // SHIELD
        reason: HttpStreamTerminationReason,
        drain: &mut HttpStreamDrain,
    ) -> bool {
        let Some(source) = state.sources.remove(&stream_id) else {
            return false;
        };
        source.termination.commit(reason);
        if matches!(
            reason,
            HttpStreamTerminationReason::Expired | HttpStreamTerminationReason::LeftUnread // SHIELD
        ) { // SHIELD
            if state.unread.len() == REMEMBERED_UNREAD { // SHIELD
                state.unread.pop_front(); // SHIELD
            } // SHIELD
            state.unread.push_back((stream_id, source.reader, reason)); // SHIELD
        } // SHIELD
        if let Some(writer) = state.response_writers.remove(&stream_id) {
            drain.response_writers.push((stream_id, writer));
        }
        drain.sources.push((stream_id, source));
        true
    }

    fn close_locked(state: &mut HttpStreamState, drain: &mut HttpStreamDrain) {
        state.closed = true;
        state.sweeper_running = false;
        let mut ids = state.sources.keys().copied().collect::<Vec<_>>();
        ids.sort_unstable();
        for id in ids {
            Self::remove_locked(state, id, HttpStreamTerminationReason::Cancelled, drain);
        }
        debug_assert!(state.response_writers.is_empty());
    }

    fn registration_clock(
        &self,
        state: &mut HttpStreamState,
        drain: &mut HttpStreamDrain,
    ) -> Option<(asyncrt::DomainToken, u64)> {
        let owner = self.owner.get()?.clone();
        match owner.mono_ms() {
            Ok(now_ms) => Some((owner, now_ms)),
            Err(_) => {
                Self::close_locked(state, drain);
                None
            }
        }
    }

    fn spawn_sweeper(self: &Arc<Self>, owner: &asyncrt::DomainToken) -> bool {
        let service = Arc::downgrade(self);
        let owner_guard = HttpSweeperOwnerGuard {
            service: service.clone(),
            armed: true,
        };
        let notify = self.sweeper_notify.clone();
        let sweeper_owner = owner.clone();
        owner
            .spawn_detached("http-stream-idle-sweeper", async move {
                let mut owner_guard = owner_guard;
                http_stream_sweeper(service, notify, sweeper_owner, &mut owner_guard).await;
            })
            .is_ok()
    }

    fn owner_lost(self: &Arc<Self>) {
        let drain = {
            let mut state = self.state.lock().unwrap();
            let mut drain = HttpStreamDrain::default();
            if !state.closed {
                Self::close_locked(&mut state, &mut drain);
            }
            drain
        };
        self.sweeper_notify.notify_one();
        drain.dispose_suppressing();
    }

    #[must_use = "a rejected HTTP stream must not publish an ID"]
    pub(crate) fn register_source(
        self: &Arc<Self>,
        source: HttpStreamSource,
        reader: Holder, // SHIELD
    ) -> Option<BodyRef> { // SHIELD
        let stream_id = BodyRef::next(); // SHIELD
        self.register(stream_id, source, None, reader) // SHIELD
            .then_some(stream_id)
    }

    #[must_use = "a rejected response stream must not publish an ID"]
    pub(crate) fn register_response_pair(
        self: &Arc<Self>,
        receiver: tokio::sync::mpsc::Receiver<Result<Vec<u8>, String>>,
        writer: ResponseStreamWriter,
        holder: Holder, // SHIELD
    ) -> Option<BodyRef> { // SHIELD
        let stream_id = BodyRef::next(); // SHIELD
        self.register(
            stream_id,
            HttpStreamSource::Receiver(receiver),
            Some(writer),
            holder,
        )
        .then_some(stream_id)
    }

    pub(crate) fn register(
        self: &Arc<Self>,
        stream_id: BodyRef, // SHIELD
        source: HttpStreamSource,
        writer: Option<ResponseStreamWriter>,
        holder: Holder, // SHIELD
    ) -> bool { // SHIELD
        let produced_by = if writer.is_some() { // SHIELD
            holder // SHIELD
        } else { // SHIELD
            Holder::HOST // SHIELD
        }; // SHIELD
        let mut candidate_source = Some(source);
        let mut candidate_writer = writer;
        let mut drain = HttpStreamDrain::default();
        let mut owner = None;
        let mut start_sweeper = false;
        let accepted = {
            let mut state = self.state.lock().unwrap();
            if state.closed {
                false
            } else if let Some((bound_owner, now_ms)) =
                self.registration_clock(&mut state, &mut drain)
            {
                Self::remove_locked(
                    &mut state,
                    stream_id,
                    HttpStreamTerminationReason::Cancelled,
                    &mut drain,
                );
                let generation = Self::next_sequence(&mut state.next_generation);
                let deadline_ms = unread_deadline_ms(now_ms); // SHIELD
                state.sources.insert(
                    stream_id,
                    HttpStreamEntry::new(
                        generation,
                        deadline_ms,
                        candidate_source.take().unwrap(), // SHIELD
                        holder, // SHIELD
                        produced_by, // SHIELD
                    ),
                );
                if let Some(writer) = candidate_writer.take() {
                    state.response_writers.insert(stream_id, writer);
                }
                if !state.sweeper_running {
                    state.sweeper_running = true;
                    start_sweeper = true;
                }
                owner = Some(bound_owner);
                true
            } else {
                false
            }
        };

        if !accepted {
            if let Some(source) = candidate_source.take() {
                let rejected = HttpStreamEntry::new(0, 0, source, Holder::HOST, Holder::HOST); // SHIELD
                rejected
                    .termination
                    .commit(HttpStreamTerminationReason::Cancelled);
                drain.sources.push((stream_id, rejected));
            }
            if let Some(writer) = candidate_writer.take() {
                drain.response_writers.push((stream_id, writer));
            }
        } else if start_sweeper {
            if !self.spawn_sweeper(owner.as_ref().unwrap()) {
                self.owner_lost();
                drain.dispose_suppressing();
                return false;
            }
        } else {
            self.sweeper_notify.notify_one();
        }
        drain.dispose_propagating();
        accepted
    }

    pub(crate) fn claim(self: &Arc<Self>, stream_id: BodyRef) -> Option<HttpStreamClaim> { // SHIELD
        let mut drain = HttpStreamDrain::default();
        let mut generation = None;
        {
            let mut state = self.state.lock().unwrap();
            if !state.closed {
                let now_ms = self
                    .registration_clock(&mut state, &mut drain)
                    .map(|(_, now_ms)| now_ms);
                if let Some(now_ms) = now_ms {
                    if state
                        .sources
                        .get(&stream_id)
                        .is_some_and(|entry| entry.is_due(now_ms))
                    {
                        Self::remove_locked(
                            &mut state,
                            stream_id,
                            HttpStreamTerminationReason::Expired,
                            &mut drain,
                        );
                    } else if let Some(stream) = state.sources.get_mut(&stream_id) {
                        stream.owners = stream.owners.saturating_add(1);
                        generation = Some(stream.generation);
                    }
                }
            }
        }
        if !drain.sources.is_empty() || !drain.response_writers.is_empty() {
            self.sweeper_notify.notify_one();
        }
        drain.dispose_propagating();
        generation.map(|generation| HttpStreamClaim {
            service: self.clone(),
            stream_id,
            generation,
            armed: true,
        })
    }

    fn release_claim(&self, stream_id: BodyRef, generation: u64) { // SHIELD
        let mut drain = HttpStreamDrain::default();
        let mut notify = false;
        {
            let mut state = self.state.lock().unwrap();
            let mut remove = false;
            if let Some(stream) = state
                .sources
                .get_mut(&stream_id)
                .filter(|stream| stream.generation == generation)
            {
                stream.owners = stream.owners.saturating_sub(1);
                remove = stream.owners == 0
                    && matches!(stream.source, HttpStreamSourceSlot::Available(_));
                notify = true;
            }
            if remove {
                Self::remove_locked(
                    &mut state,
                    stream_id,
                    HttpStreamTerminationReason::Cancelled,
                    &mut drain,
                );
            }
        }
        if notify {
            self.sweeper_notify.notify_one();
        }
        drain.dispose_propagating();
    }

    pub(crate) fn checkout_source(
        self: &Arc<Self>,
        stream_id: BodyRef, // SHIELD
    ) -> Result<(HttpSourceLease, HttpStreamSource), String> {
        self.checkout(stream_id, HttpSourceLeaseMode::Pull, None)
    }

    pub(crate) fn checkout_transfer(
        self: &Arc<Self>,
        stream_id: BodyRef, // SHIELD
        claim_generation: Option<u64>,
    ) -> Result<HttpTransferredStream, String> {
        let (lease, source) =
            self.checkout(stream_id, HttpSourceLeaseMode::Transfer, claim_generation)?;
        Ok(HttpTransferredStream {
            inner: http_chunk_stream(source),
            lease: HttpTransferLease::new(lease),
            finished: false,
        })
    }

    fn checkout(
        self: &Arc<Self>,
        stream_id: BodyRef, // SHIELD
        mode: HttpSourceLeaseMode,
        claim_generation: Option<u64>,
    ) -> Result<(HttpSourceLease, HttpStreamSource), String> {
        let mut drain = HttpStreamDrain::default();
        let mut checkout = None;
        let mut error = None;
        {
            let mut state = self.state.lock().unwrap();
            if state.closed {
                error = Some(Self::unknown_error(stream_id));
            } else {
                let now_ms = self
                    .registration_clock(&mut state, &mut drain)
                    .map(|(_, now_ms)| now_ms);
                if let Some(now_ms) = now_ms {
                    if state
                        .sources
                        .get(&stream_id)
                        .is_some_and(|entry| entry.is_due(now_ms))
                    {
                        Self::remove_locked(
                            &mut state,
                            stream_id,
                            HttpStreamTerminationReason::Expired,
                            &mut drain,
                        );
                        error = Some(Self::expired_error(stream_id));
                    } else if !state.sources.contains_key(&stream_id) {
                        error = Some(Self::gone_error(&state, stream_id)); // SHIELD
                    } else {
                        let token = Self::next_sequence(&mut state.next_token);
                        let entry = state.sources.get_mut(&stream_id).unwrap();
                        if claim_generation.is_some_and(|generation| {
                            generation != entry.generation || entry.owners == 0
                        }) {
                            error = Some(Self::unknown_error(stream_id));
                        } else {
                            let leased = HttpStreamSourceSlot::Leased { token, mode };
                            match std::mem::replace(&mut entry.source, leased) {
                                HttpStreamSourceSlot::Available(source) => {
                                    if claim_generation.is_some() {
                                        entry.owners = entry.owners.saturating_sub(1);
                                    }
                                    checkout = Some((
                                        entry.generation,
                                        token,
                                        entry.termination.clone(),
                                        source,
                                    ));
                                }
                                occupied @ HttpStreamSourceSlot::Leased { .. } => {
                                    entry.source = occupied;
                                    error = Some(format!(
                                        "HTTP stream {stream_id} source is checked out"
                                    ));
                                }
                            }
                        }
                    }
                } else {
                    error = Some(Self::unknown_error(stream_id));
                }
            }
        }
        self.sweeper_notify.notify_one();
        drain.dispose_propagating();
        if let Some((generation, token, termination, source)) = checkout {
            Ok((
                HttpSourceLease {
                    service: self.clone(),
                    stream_id,
                    generation,
                    token,
                    mode,
                    termination,
                    settled: false,
                },
                source,
            ))
        } else {
            Err(error.unwrap_or_else(|| Self::unknown_error(stream_id)))
        }
    }

    pub(crate) fn complete_pull(
        &self,
        lease: &HttpSourceLease,
        source: HttpStreamSource,
        result: Result<Option<Vec<u8>>, String>,
    ) -> Result<Option<Vec<u8>>, String> {
        let mut source = Some(source);
        let mut drain = HttpStreamDrain::default();
        let (answer, waiter) = {
            let mut state = self.state.lock().unwrap();
            let reason = lease.termination.reason();
            let matches = state.sources.get(&lease.stream_id).is_some_and(|entry| {
                entry.generation == lease.generation
                    && matches!(
                        entry.source,
                        HttpStreamSourceSlot::Leased {
                            token,
                            mode: HttpSourceLeaseMode::Pull,
                        } if token == lease.token
                    )
            });
            let answer = if reason != HttpStreamTerminationReason::Live || !matches {
                Self::termination_result(lease.stream_id, reason)
            } else {
                match result {
                    Ok(Some(bytes)) => {
                        let now_ms = self.owner.get().and_then(|owner| owner.mono_ms().ok());
                        if let Some(now_ms) = now_ms {
                            let entry = state.sources.get_mut(&lease.stream_id).unwrap();
                            entry.source = HttpStreamSourceSlot::Available(source.take().unwrap());
                            entry.deadline_ms = unread_deadline_ms(now_ms); // SHIELD
                            Ok(Some(bytes))
                        } else {
                            Self::close_locked(&mut state, &mut drain);
                            Err(GIVEN_UP.to_string()) // SHIELD
                        }
                    }
                    Ok(None) => {
                        Self::remove_locked(
                            &mut state,
                            lease.stream_id,
                            HttpStreamTerminationReason::Finished,
                            &mut drain,
                        );
                        Ok(None)
                    }
                    Err(error) => {
                        Self::remove_locked(
                            &mut state,
                            lease.stream_id,
                            HttpStreamTerminationReason::Finished,
                            &mut drain,
                        );
                        Err(error)
                    }
                }
            };
            let waiter = lease.termination.take_waiter();
            (answer, waiter)
        };
        if let Some(source) = source {
            drain.detached_sources.push((lease.stream_id, source));
        }
        self.sweeper_notify.notify_one();
        dispose_http_completion(waiter, drain);
        answer
    }

    fn transferred_activity(
        &self,
        stream_id: BodyRef, // SHIELD
        generation: u64,
        token: u64,
        termination: &HttpStreamTermination,
    ) -> Result<(), HttpStreamTerminationReason> {
        let mut state = self.state.lock().unwrap();
        let reason = termination.reason();
        if reason != HttpStreamTerminationReason::Live {
            return Err(reason);
        }
        let Some(entry) = state.sources.get_mut(&stream_id).filter(|entry| {
            entry.generation == generation
                && matches!(
                    entry.source,
                    HttpStreamSourceSlot::Leased {
                        token: current,
                        mode: HttpSourceLeaseMode::Transfer,
                    } if current == token
                )
        }) else {
            return Err(termination.reason());
        };
        let Some(now_ms) = self.owner.get().and_then(|owner| owner.mono_ms().ok()) else {
            return Err(HttpStreamTerminationReason::Cancelled);
        };
        entry.deadline_ms = unread_deadline_ms(now_ms); // SHIELD
        Ok(())
    }

    fn finish_lease(
        &self,
        stream_id: BodyRef, // SHIELD
        generation: u64,
        token: u64,
        mode: HttpSourceLeaseMode,
        termination: &HttpStreamTermination,
        requested_reason: HttpStreamTerminationReason,
    ) -> HttpStreamTerminationReason {
        let mut drain = HttpStreamDrain::default();
        let winning_reason = {
            let mut state = self.state.lock().unwrap();
            let matches = state.sources.get(&stream_id).is_some_and(|entry| {
                entry.generation == generation
                    && matches!(
                        entry.source,
                        HttpStreamSourceSlot::Leased {
                            token: current,
                            mode: current_mode,
                        } if current == token && current_mode == mode
                    )
            });
            if matches {
                let committed_reason = termination.reason();
                let removal_reason = if committed_reason == HttpStreamTerminationReason::Live {
                    requested_reason
                } else {
                    committed_reason
                };
                Self::remove_locked(&mut state, stream_id, removal_reason, &mut drain);
            }
            let reason = termination.reason();
            if reason == HttpStreamTerminationReason::Live {
                HttpStreamTerminationReason::Cancelled
            } else {
                reason
            }
        };
        self.sweeper_notify.notify_one();
        drain.dispose_suppressing();
        winning_reason
    }

    fn cancel_lease(&self, lease: &HttpSourceLease) {
        self.finish_lease(
            lease.stream_id,
            lease.generation,
            lease.token,
            lease.mode,
            &lease.termination,
            HttpStreamTerminationReason::Cancelled,
        );
    }

    pub(crate) fn cancel_source(&self, stream_id: BodyRef) { // SHIELD
        let mut drain = HttpStreamDrain::default();
        {
            let mut state = self.state.lock().unwrap();
            Self::remove_locked(
                &mut state,
                stream_id,
                HttpStreamTerminationReason::Cancelled,
                &mut drain,
            );
        }
        self.sweeper_notify.notify_one();
        drain.dispose_propagating();
    }

    fn leave_unread(&self, stream_id: BodyRef) { // SHIELD
        let mut drain = HttpStreamDrain::default();
        {
            let mut state = self.state.lock().unwrap();
            let left = state.sources.get(&stream_id).is_some_and(|entry| { // SHIELD
                entry.owners == 0 && matches!(entry.source, HttpStreamSourceSlot::Available(_)) // SHIELD
            }); // SHIELD
            if left { // SHIELD
                let reason = HttpStreamTerminationReason::LeftUnread; // SHIELD
                Self::remove_locked(&mut state, stream_id, reason, &mut drain); // SHIELD
            }
        }
        self.sweeper_notify.notify_one();
        drain.dispose_suppressing();
    }

    pub(crate) fn begin_activity(
        self: &Arc<Self>,
        stream_id: BodyRef, // SHIELD
        kind: HttpStreamActivityKind,
    ) -> Result<HttpStreamActivity, HttpStreamActivityError> {
        let mut drain = HttpStreamDrain::default();
        let mut acquired = None;
        let mut error = None;
        {
            let mut state = self.state.lock().unwrap();
            if state.closed {
                error = Some(HttpStreamActivityError::Closed);
            } else {
                let now_ms = self
                    .registration_clock(&mut state, &mut drain)
                    .map(|(_, now_ms)| now_ms);
                if let Some(now_ms) = now_ms {
                    if state
                        .sources
                        .get(&stream_id)
                        .is_some_and(|entry| entry.is_due(now_ms))
                    {
                        Self::remove_locked(
                            &mut state,
                            stream_id,
                            HttpStreamTerminationReason::Expired,
                            &mut drain,
                        );
                        error = Some(HttpStreamActivityError::Gone);
                    } else {
                        let endpoints = state
                            .response_writers
                            .get(&stream_id)
                            .map(|writer| (writer.writer.clone(), writer.finished.clone()));
                        if let (Some(entry), Some((writer, finished))) =
                            (state.sources.get_mut(&stream_id), endpoints)
                        {
                            if entry.closing {
                                error = Some(HttpStreamActivityError::Closing);
                            } else {
                                match kind {
                                    HttpStreamActivityKind::Write => {
                                        entry.active_writes = entry.active_writes.saturating_add(1)
                                    }
                                    HttpStreamActivityKind::Close => {
                                        entry.active_closes = entry.active_closes.saturating_add(1);
                                        entry.closing = true;
                                    }
                                }
                                acquired = Some((writer, finished, entry.generation));
                            }
                        }
                    }
                } else if state.closed {
                    error = Some(HttpStreamActivityError::Closed);
                }
            }
        }
        self.sweeper_notify.notify_one();
        drain.dispose_propagating();
        let Some((writer, finished, generation)) = acquired else {
            return Err(error.unwrap_or(HttpStreamActivityError::Gone));
        };
        Ok(HttpStreamActivity {
            writer,
            finished,
            lease: HttpStreamActivityLease {
                service: self.clone(),
                stream_id,
                generation,
                kind,
                active: true,
            },
        })
    }

    fn finish_activity(
        &self,
        stream_id: BodyRef, // SHIELD
        generation: u64,
        kind: HttpStreamActivityKind,
        remove_writer: bool,
    ) {
        let mut removed_writer = None;
        {
            let mut state = self.state.lock().unwrap();
            let now_ms = self.owner.get().and_then(|owner| owner.mono_ms().ok());
            if let Some(entry) = state
                .sources
                .get_mut(&stream_id)
                .filter(|entry| entry.generation == generation)
            {
                match kind {
                    HttpStreamActivityKind::Write => {
                        entry.active_writes = entry.active_writes.saturating_sub(1)
                    }
                    HttpStreamActivityKind::Close => {
                        entry.active_closes = entry.active_closes.saturating_sub(1);
                        entry.closing = false;
                    }
                }
                if let Some(now_ms) = now_ms {
                    entry.deadline_ms = unread_deadline_ms(now_ms); // SHIELD
                }
                if remove_writer {
                    removed_writer = state.response_writers.remove(&stream_id);
                }
            }
        }
        self.sweeper_notify.notify_one();
        drop(removed_writer);
    }

    fn abandon_activity(&self, stream_id: BodyRef, generation: u64, kind: HttpStreamActivityKind) { // SHIELD
        {
            let mut state = self.state.lock().unwrap();
            if let Some(entry) = state
                .sources
                .get_mut(&stream_id)
                .filter(|entry| entry.generation == generation)
            {
                match kind {
                    HttpStreamActivityKind::Write => {
                        entry.active_writes = entry.active_writes.saturating_sub(1)
                    }
                    HttpStreamActivityKind::Close => {
                        entry.active_closes = entry.active_closes.saturating_sub(1);
                        entry.closing = false;
                    }
                }
            }
        }
        self.sweeper_notify.notify_one();
    }

    fn cancel_activity_pair(
        &self,
        stream_id: BodyRef, // SHIELD
        generation: u64,
        kind: HttpStreamActivityKind,
    ) {
        let mut drain = HttpStreamDrain::default();
        {
            let mut state = self.state.lock().unwrap();
            let matches = state
                .sources
                .get(&stream_id)
                .is_some_and(|entry| entry.generation == generation);
            if matches {
                if let Some(entry) = state.sources.get_mut(&stream_id) {
                    match kind {
                        HttpStreamActivityKind::Write => {
                            entry.active_writes = entry.active_writes.saturating_sub(1)
                        }
                        HttpStreamActivityKind::Close => {
                            entry.active_closes = entry.active_closes.saturating_sub(1)
                        }
                    }
                }
                Self::remove_locked(
                    &mut state,
                    stream_id,
                    HttpStreamTerminationReason::Cancelled,
                    &mut drain,
                );
            }
        }
        self.sweeper_notify.notify_one();
        drain.dispose_propagating();
    }

    pub(crate) fn writer_close_watch(
        &self,
        stream_id: BodyRef, // SHIELD
    ) -> Option<ResponseStreamCloseWatch> {
        let state = self.state.lock().unwrap();
        if state.closed {
            return None;
        }
        state
            .response_writers
            .get(&stream_id)
            .map(|stream| (stream.writer.clone(), stream.finished.subscribe()))
    }

    fn sweep_step(&self, owner: &asyncrt::DomainToken) -> (HttpSweepWait, HttpStreamDrain) {
        let mut drain = HttpStreamDrain::default();
        let wait = {
            let mut state = self.state.lock().unwrap();
            if state.closed {
                state.sweeper_running = false;
                HttpSweepWait::Exit
            } else if let Ok(now_ms) = owner.mono_ms() {
                let mut due = state
                    .sources
                    .iter()
                    .filter_map(|(id, entry)| entry.is_due(now_ms).then_some(*id))
                    .collect::<Vec<_>>();
                due.sort_unstable();
                for id in due {
                    Self::remove_locked(
                        &mut state,
                        id,
                        HttpStreamTerminationReason::Expired,
                        &mut drain,
                    );
                }
                if state.sources.is_empty() {
                    state.sweeper_running = false;
                    HttpSweepWait::Exit
                } else if let Some(deadline_ms) = state
                    .sources
                    .values()
                    .filter(|entry| entry.is_expiry_eligible())
                    .map(|entry| entry.deadline_ms)
                    .min()
                {
                    HttpSweepWait::Deadline(deadline_ms)
                } else {
                    HttpSweepWait::Notification
                }
            } else {
                Self::close_locked(&mut state, &mut drain);
                HttpSweepWait::Exit
            }
        };
        (wait, drain)
    }
}

impl Drop for HttpStreamService {
    fn drop(&mut self) {
        let state = match self.state.get_mut() {
            Ok(state) => state,
            Err(poisoned) => poisoned.into_inner(),
        };
        let mut drain = HttpStreamDrain::default();
        Self::close_locked(state, &mut drain);
        drain.dispose_suppressing();
    }
}

async fn http_stream_sweeper(
    service: Weak<HttpStreamService>,
    notify: Arc<tokio::sync::Notify>,
    owner: asyncrt::DomainToken,
    owner_guard: &mut HttpSweeperOwnerGuard,
) {
    loop {
        let notified = notify.notified();
        let Some(service) = service.upgrade() else {
            return;
        };
        let (wait, drain) = service.sweep_step(&owner);
        drop(service);
        drain.dispose_suppressing();
        match wait {
            HttpSweepWait::Exit => {
                owner_guard.disarm();
                return;
            }
            HttpSweepWait::Notification => notified.await,
            HttpSweepWait::Deadline(deadline_ms) => {
                let Ok(sleep) = owner.sleep_until(deadline_ms) else {
                    return;
                };
                crate::asyncrt::select_biased! {
                    "a registry notification wins a deadline tie so the next sweep uses the refreshed deadline";
                    _ = notified => {}
                    _ = sleep => {}
                }
            }
        }
    }
}

#[derive(Clone, Copy)]
pub(crate) enum HttpStreamActivityKind {
    Write,
    Close,
}

#[derive(Clone, Copy)]
pub(crate) enum HttpStreamActivityError {
    Closed,
    Gone,
    Closing,
}

impl HttpStreamActivityError {
    pub(crate) fn write_message(self) -> &'static str {
        match self {
            Self::Closed => HTTP_STREAM_REGISTRATION_CLOSED,
            Self::Gone | Self::Closing => RESPONSE_STREAM_CONSUMER_CANCELED,
        }
    }
}

struct HttpStreamActivityLease {
    service: Arc<HttpStreamService>,
    stream_id: BodyRef, // SHIELD
    generation: u64,
    kind: HttpStreamActivityKind,
    active: bool,
}

pub(crate) struct HttpStreamActivity {
    writer: tokio::sync::mpsc::Sender<Result<Vec<u8>, String>>,
    finished: tokio::sync::watch::Sender<bool>,
    lease: HttpStreamActivityLease,
}

impl HttpStreamActivityLease {
    fn succeed(mut self, remove_writer: bool) {
        self.active = false;
        self.service
            .finish_activity(self.stream_id, self.generation, self.kind, remove_writer);
    }

    fn cancel_pair(mut self) {
        self.active = false;
        self.service
            .cancel_activity_pair(self.stream_id, self.generation, self.kind);
    }
}

impl Drop for HttpStreamActivityLease {
    fn drop(&mut self) {
        if self.active {
            self.service
                .abandon_activity(self.stream_id, self.generation, self.kind);
        }
    }
}

pub(crate) struct HttpSourceLease {
    service: Arc<HttpStreamService>,
    stream_id: BodyRef, // SHIELD
    generation: u64,
    token: u64,
    mode: HttpSourceLeaseMode,
    pub(crate) termination: Arc<HttpStreamTermination>,
    pub(crate) settled: bool,
}

struct HttpPull {
    lease: HttpSourceLease,
    source: HttpStreamSource,
}

impl Drop for HttpSourceLease {
    fn drop(&mut self) {
        if self.settled {
            return;
        }
        let waiter = self.termination.take_waiter();
        self.service.cancel_lease(self);
        dispose_http_waiter_suppressing(waiter);
    }
}

struct HttpTransferLease {
    inner: Option<HttpSourceLease>,
}

impl HttpTransferLease {
    fn new(lease: HttpSourceLease) -> Self {
        debug_assert_eq!(lease.mode, HttpSourceLeaseMode::Transfer);
        Self { inner: Some(lease) }
    }

    fn termination(&self) -> &HttpStreamTermination {
        &self.inner.as_ref().unwrap().termination
    }

    fn stream_id(&self) -> BodyRef { // SHIELD
        self.inner.as_ref().unwrap().stream_id
    }

    fn successful_activity(&self) -> Result<(), HttpStreamTerminationReason> {
        let lease = self.inner.as_ref().unwrap();
        let result = lease.service.transferred_activity(
            lease.stream_id,
            lease.generation,
            lease.token,
            &lease.termination,
        );
        dispose_http_waiter_suppressing(lease.termination.take_waiter());
        result
    }

    fn finish(
        &mut self,
        requested_reason: HttpStreamTerminationReason,
    ) -> HttpStreamTerminationReason {
        let mut lease = self.inner.take().unwrap();
        lease.settled = true;
        let waiter = lease.termination.take_waiter();
        let winning_reason = lease.service.finish_lease(
            lease.stream_id,
            lease.generation,
            lease.token,
            lease.mode,
            &lease.termination,
            requested_reason,
        );
        dispose_http_waiter_suppressing(waiter);
        winning_reason
    }
}

pub(crate) struct HttpTransferredStream {
    lease: HttpTransferLease,
    inner: HttpChunkStream,
    finished: bool,
}

enum HttpTransferredEvent {
    Chunk(Vec<u8>),
    Error(String),
    End,
    Terminated(HttpStreamTerminationReason),
}

fn transferred_termination_poll(
    stream_id: BodyRef, // SHIELD
    reason: HttpStreamTerminationReason,
) -> std::task::Poll<Option<Result<Vec<u8>, String>>> {
    match HttpStreamService::termination_result(stream_id, reason) {
        Ok(None) => std::task::Poll::Ready(None),
        Ok(Some(bytes)) => std::task::Poll::Ready(Some(Ok(bytes))),
        Err(error) => std::task::Poll::Ready(Some(Err(error))),
    }
}

impl HttpTransferredStream {
    fn reader(&self) -> Holder { // SHIELD
        let lease = self.lease.inner.as_ref().unwrap(); // SHIELD
        let state = lease.service.state.lock().unwrap(); // SHIELD
        let entry = state.sources.get(&lease.stream_id); // SHIELD
        entry.map_or(Holder::HOST, |entry| entry.reader) // SHIELD
    } // SHIELD

    fn termination_handle(&self) -> Arc<HttpStreamTermination> {
        self.lease.inner.as_ref().unwrap().termination.clone()
    }

    fn poll_event(
        &mut self,
        context: &mut std::task::Context<'_>,
    ) -> std::task::Poll<HttpTransferredEvent> {
        debug_assert!(!self.finished);
        if let std::task::Poll::Ready(reason) = self.lease.termination().poll_reason(context) {
            return std::task::Poll::Ready(HttpTransferredEvent::Terminated(reason));
        }
        match self.inner.as_mut().poll_next(context) {
            std::task::Poll::Ready(Some(Ok(bytes))) => match self.lease.successful_activity() {
                Ok(()) => std::task::Poll::Ready(HttpTransferredEvent::Chunk(bytes)),
                Err(reason) => std::task::Poll::Ready(HttpTransferredEvent::Terminated(reason)),
            },
            std::task::Poll::Ready(Some(Err(error))) => {
                std::task::Poll::Ready(HttpTransferredEvent::Error(error))
            }
            std::task::Poll::Ready(None) => std::task::Poll::Ready(HttpTransferredEvent::End),
            std::task::Poll::Pending => match self.lease.termination().poll_reason(context) {
                std::task::Poll::Ready(reason) => {
                    std::task::Poll::Ready(HttpTransferredEvent::Terminated(reason))
                }
                std::task::Poll::Pending => std::task::Poll::Pending,
            },
        }
    }

    fn finish(
        &mut self,
        requested_reason: HttpStreamTerminationReason,
    ) -> HttpStreamTerminationReason {
        let winning_reason = self.lease.finish(requested_reason);
        self.finished = true;
        winning_reason
    }

    fn finish_poll(
        &mut self,
        requested_reason: HttpStreamTerminationReason,
    ) -> std::task::Poll<Option<Result<Vec<u8>, String>>> {
        let stream_id = self.lease.stream_id();
        let winning_reason = self.finish(requested_reason);
        transferred_termination_poll(stream_id, winning_reason)
    }
}

impl futures_util::Stream for HttpTransferredStream {
    type Item = Result<Vec<u8>, String>;

    fn poll_next(
        mut self: Pin<&mut Self>,
        context: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        if self.finished {
            return std::task::Poll::Ready(None);
        }
        let this = self.as_mut().get_mut();
        match this.poll_event(context) {
            std::task::Poll::Ready(HttpTransferredEvent::Chunk(bytes)) => {
                std::task::Poll::Ready(Some(Ok(bytes)))
            }
            std::task::Poll::Ready(HttpTransferredEvent::Error(error)) => {
                let stream_id = this.lease.stream_id();
                let winning_reason = this.finish(HttpStreamTerminationReason::Finished);
                if winning_reason == HttpStreamTerminationReason::Finished {
                    std::task::Poll::Ready(Some(Err(error)))
                } else {
                    transferred_termination_poll(stream_id, winning_reason)
                }
            }
            std::task::Poll::Ready(HttpTransferredEvent::End) => {
                this.finish_poll(HttpStreamTerminationReason::Finished)
            }
            std::task::Poll::Ready(HttpTransferredEvent::Terminated(reason)) => {
                this.finish_poll(reason)
            }
            std::task::Poll::Pending => std::task::Poll::Pending,
        }
    }
}

#[derive(Default)]
pub(crate) struct ReadLately { // SHIELD
    writes: u64, // SHIELD
    reads: u64, // SHIELD
    bodies: Vec<LastRead>, // SHIELD
} // SHIELD

struct LastRead { // SHIELD
    stream_id: BodyRef, // SHIELD
    writes: u64, // SHIELD
    reads: u64, // SHIELD
} // SHIELD

impl ReadLately { // SHIELD
    const BODIES: usize = 4; // SHIELD
    const LATELY: u64 = 4; // SHIELD

    pub(crate) fn read(&mut self, stream_id: BodyRef) { // SHIELD
        self.reads += 1; // SHIELD
        self.bodies.retain(|body| body.stream_id != stream_id); // SHIELD
        if self.bodies.len() == Self::BODIES { // SHIELD
            self.bodies.remove(0); // SHIELD
        } // SHIELD
        self.bodies.push(LastRead { // SHIELD
            stream_id, // SHIELD
            writes: self.writes, // SHIELD
            reads: self.reads, // SHIELD
        }); // SHIELD
    } // SHIELD

    pub(crate) fn writes(&mut self) -> Vec<BodyRef> { // SHIELD
        self.writes += 1; // SHIELD
        let (writes, reads) = (self.writes, self.reads); // SHIELD
        self.bodies.retain(|body| { // SHIELD
            writes - body.writes <= Self::LATELY || reads - body.reads <= Self::LATELY // SHIELD
        }); // SHIELD
        self.bodies.iter().map(|body| body.stream_id).collect() // SHIELD
    }
}

pub(crate) struct HttpStreamHold { // SHIELD
    service: Arc<HttpStreamService>,
    bodies: Vec<(BodyRef, u64)>, // SHIELD
} // SHIELD

impl HttpStreamService {
    pub(crate) fn hold(self: &Arc<Self>, stream_ids: Vec<BodyRef>) -> HttpStreamHold { // SHIELD
        let mut bodies = Vec::new(); // SHIELD
        if !stream_ids.is_empty() { // SHIELD
            let mut state = self.state.lock().unwrap();
            for stream_id in stream_ids { // SHIELD
                if let Some(entry) = state.sources.get_mut(&stream_id) {
                    entry.holds += 1; // SHIELD
                    bodies.push((stream_id, entry.generation)); // SHIELD
                } // SHIELD
            } // SHIELD
        } // SHIELD
        HttpStreamHold { // SHIELD
            service: self.clone(),
            bodies,
        }
    }
}

impl Drop for HttpStreamHold { // SHIELD
    fn drop(&mut self) {
        if self.bodies.is_empty() { // SHIELD
            return; // SHIELD
        } // SHIELD
        { // SHIELD
            let mut state = self.service.state.lock().unwrap(); // SHIELD
            let now_ms = self
                .service
                .owner
                .get()
                .and_then(|owner| owner.mono_ms().ok());
            for (stream_id, generation) in &self.bodies { // SHIELD
                let Some(entry) = state
                    .sources
                    .get_mut(stream_id)
                    .filter(|entry| entry.generation == *generation) // SHIELD
                else { // SHIELD
                    continue; // SHIELD
                }; // SHIELD
                entry.holds = entry.holds.saturating_sub(1); // SHIELD
                if let Some(now_ms) = now_ms {
                    entry.deadline_ms = unread_deadline_ms(now_ms); // SHIELD
                } // SHIELD
            } // SHIELD
        } // SHIELD
        self.service.sweeper_notify.notify_one(); // SHIELD
    }
}

pub(crate) struct HttpStreamClaim {
    pub(crate) service: Arc<HttpStreamService>,
    stream_id: BodyRef, // SHIELD
    generation: u64,
    armed: bool,
}

impl HttpStreamClaim {
}

impl Drop for HttpStreamClaim {
    fn drop(&mut self) {
        if self.armed {
            self.armed = false;
            let service = self.service.clone();
            let stream_id = self.stream_id;
            let generation = self.generation;
            run_http_cleanup_from_drop(move || {
                service.release_claim(stream_id, generation);
            });
        }
    }
}

pub(crate) fn http_stream_service() -> Arc<HttpStreamService> {
    asyncrt::runtime_services().http_streams()
}

fn claim_http_stream(stream_id: BodyRef) -> Option<HttpStreamClaim> { // SHIELD
    http_stream_service().claim(stream_id)
}

struct AnswerBody { // SHIELD
    service: Arc<HttpStreamService>,
    id: BodyRef,
}

impl Drop for AnswerBody { // SHIELD
    fn drop(&mut self) {
        self.service.leave_unread(self.id); // SHIELD
    } // SHIELD
}

#[derive(Default)]
pub(crate) struct RequestAnswers(std::sync::Mutex<Vec<AnswerBody>>); // SHIELD

impl RequestAnswers { // SHIELD
    fn add(&self, service: &Arc<HttpStreamService>, id: BodyRef) { // SHIELD
        let mut bodies = self.0.lock().unwrap(); // SHIELD
        if bodies.len() == bodies.capacity() { // SHIELD
            let state = service.state.lock().unwrap(); // SHIELD
            let (left, over): (Vec<_>, Vec<_>) = std::mem::take(&mut *bodies) // SHIELD
                .into_iter()
                .partition(|body| state.sources.contains_key(&body.id)); // SHIELD
            drop(state);
            drop(over);
            *bodies = left; // SHIELD
        } // SHIELD
        bodies.push(AnswerBody { service: service.clone(), id }); // SHIELD
    } // SHIELD

    pub(crate) fn split(&self, id: BodyRef, service: &Arc<HttpStreamService>, halves: (BodyRef, BodyRef)) { // SHIELD
        if self.0.lock().unwrap().iter().any(|body| body.id == id) { // SHIELD
            self.add(service, halves.0); // SHIELD
            self.add(service, halves.1); // SHIELD
        } // SHIELD
    } // SHIELD
} // SHIELD

pub(crate) struct AnswerBodies { // SHIELD
    service: Arc<HttpStreamService>,
    caller: Holder, // SHIELD
    request: Option<Arc<RequestAnswers>>, // SHIELD
} // SHIELD

impl AnswerBodies { // SHIELD
    pub(crate) fn of( // SHIELD
        service: Arc<HttpStreamService>,
        caller: Holder, // SHIELD
        request: Option<Arc<RequestAnswers>>, // SHIELD
    ) -> Self { // SHIELD
        Self { service, caller, request } // SHIELD
    }

    #[must_use = "a rejected HTTP stream must not publish an ID"]
    pub(crate) fn register(&self, source: HttpStreamSource) -> Option<BodyRef> { // SHIELD
        let id = self.service.register_source(source, self.caller)?; // SHIELD
        if let Some(request) = &self.request { // SHIELD
            request.add(&self.service, id); // SHIELD
        } // SHIELD
        Some(id) // SHIELD
    } // SHIELD
}

pub(crate) fn encode_http_response(
    mut response: HttpResponse,
    ws_target: bool,
    answers: &AnswerBodies, // SHIELD
) -> Result<String, String> {
    let mut obj = serde_json::json!({
        "status": response.status,
        "headers": response.headers,
    });
    if ws_target {
        let target = match response.websocket.as_ref() {
            Some(HttpResponseWebSocket::Cell(target)) => Some(target),
            _ => None,
        };
        obj["wsTarget"] = serde_json::json!(target);
    }
    if let Some(stream) = response.stream.take() {
        let Some(stream_id) = answers.register(HttpStreamSource::Stream(stream)) else { // SHIELD
            return Err(HTTP_STREAM_REGISTRATION_CLOSED.into());
        };
        obj["streamId"] = serde_json::json!(stream_id.number()); // SHIELD
    } else {
        match std::str::from_utf8(&response.body) {
            Ok(text) => obj["body"] = serde_json::Value::String(text.into()),
            Err(_) => obj["bodyBytes"] = serde_json::json!(response.body),
        }
    }
    Ok(obj.to_string())
}

pub struct RequestBodyGuard(pub(crate) Option<HttpStreamClaim>);

impl RequestBodyGuard {
    pub fn of(body: &RequestBody) -> Self {
        Self(body.stream_id().and_then(claim_http_stream))
    }

    pub(crate) fn transferred(claim: HttpStreamClaim) -> Self {
        Self(Some(claim))
    }

    pub fn disarm(&mut self) {
        drop(self.0.take());
    }
}

impl Drop for RequestBodyGuard {
    fn drop(&mut self) {
        let claim = self.0.take();
        run_http_cleanup_from_drop(|| drop(claim));
    }
}

pub fn take_body_stream(stream_id: BodyRef) -> Result<HttpChunkStream, String> { // SHIELD
    http_stream_service()
        .checkout_transfer(stream_id, None)
        .map(|source| Box::pin(source) as HttpChunkStream)
}

pub(crate) async fn next_http_stream_chunk(
    source: &mut HttpStreamSource,
) -> Result<Option<Vec<u8>>, String> {
    match source {
        HttpStreamSource::Receiver(receiver) => match receiver.recv().await {
            Some(Ok(bytes)) => Ok(Some(bytes)),
            Some(Err(error)) => Err(error),
            None => Ok(None),
        },
        HttpStreamSource::Stream(stream) => stream.next().await.transpose(),
    }
}

pub(crate) fn settle_http_stream_read(
    mut lease: HttpSourceLease,
    source: HttpStreamSource,
    next: Option<Result<Option<Vec<u8>>, String>>,
) -> Result<Option<Vec<u8>>, String> {
    lease.settled = true;
    let service = lease.service.clone();
    let result = next.unwrap_or_else(|| {
        HttpStreamService::termination_result(lease.stream_id, lease.termination.reason())
    });
    service.complete_pull(&lease, source, result)
}

pub(crate) fn http_stream_read(
    service: Arc<HttpStreamService>,
    stream_id: BodyRef, // SHIELD
) -> impl std::future::Future<Output = Result<Option<Vec<u8>>, String>> + Send + 'static {
    let checkout = service.checkout_source(stream_id);
    async move {
        let (lease, source) = checkout?;
        let mut pull = HttpPull { lease, source };
        let termination = pull.lease.termination.clone();
        let next = crate::asyncrt::select! {
            result = next_http_stream_chunk(&mut pull.source) => Some(result),
            _ = futures_util::future::poll_fn(|context| termination.poll_reason(context)) => None,
        };
        let HttpPull { lease, source } = pull;
        settle_http_stream_read(lease, source, next)
    }
}

pub(crate) async fn response_stream_write(
    service: Arc<HttpStreamService>,
    stream_id: BodyRef, // SHIELD
    bytes: Option<Vec<u8>>,
) -> Result<(), String> {
    let Some(bytes) = bytes else {
        return Err("response stream chunks must be ArrayBuffer views".into());
    };
    let activity = service
        .begin_activity(stream_id, HttpStreamActivityKind::Write)
        .map_err(|error| error.write_message().to_string())?;
    if activity.writer.send(Ok(bytes)).await.is_err() {
        activity.lease.cancel_pair();
        return Err(RESPONSE_STREAM_CONSUMER_CANCELED.into());
    }
    activity.lease.succeed(false);
    Ok(())
}

pub(crate) async fn response_stream_close(
    service: Arc<HttpStreamService>,
    stream_id: BodyRef, // SHIELD
    error: String,
) -> Result<(), String> {
    let activity = match service.begin_activity(stream_id, HttpStreamActivityKind::Close) {
        Ok(activity) => activity,
        Err(HttpStreamActivityError::Closed) => return Err(HTTP_STREAM_REGISTRATION_CLOSED.into()),
        Err(HttpStreamActivityError::Gone) => return Ok(()),
        Err(HttpStreamActivityError::Closing) => {
            return Err(RESPONSE_STREAM_CLOSE_IN_PROGRESS.into())
        }
    };
    if error.is_empty() {
        let _ = activity.finished.send(true);
    } else {
        if activity.writer.send(Err(error)).await.is_err() {
            activity.lease.cancel_pair();
            return Ok(());
        }
        let _ = activity.finished.send(true);
    }
    activity.lease.succeed(true);
    Ok(())
}

fn http_chunk_stream(source: HttpStreamSource) -> HttpChunkStream {
    match source {
        HttpStreamSource::Receiver(receiver) => {
            Box::pin(tokio_stream::wrappers::ReceiverStream::new(receiver))
        }
        HttpStreamSource::Stream(stream) => stream,
    }
}

pub(crate) type HttpTeePump = Pin<Box<dyn std::future::Future<Output = ()> + Send>>;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum HttpTeeSendOutcome {
    Sent,
    BranchClosed,
    SourceTerminated,
}

async fn reserve_http_tee_send(
    sender: &tokio::sync::mpsc::Sender<Result<Vec<u8>, String>>,
    item: Result<Vec<u8>, String>,
    termination: &HttpStreamTermination,
) -> HttpTeeSendOutcome {
    let reservation = asyncrt::select_biased! {
        "a capacity reservation wins a tie because termination is rechecked before the send";
        reservation = sender.reserve() => Some(reservation),
        _ = futures_util::future::poll_fn(|context| termination.poll_reason(context)) => None,
    };
    if termination.reason() != HttpStreamTerminationReason::Live {
        return HttpTeeSendOutcome::SourceTerminated;
    }
    match reservation {
        Some(Ok(permit)) => {
            permit.send(item);
            HttpTeeSendOutcome::Sent
        }
        Some(Err(_)) => HttpTeeSendOutcome::BranchClosed,
        None => HttpTeeSendOutcome::SourceTerminated,
    }
}

async fn fan_out_http_tee_item(
    tx1: &tokio::sync::mpsc::Sender<Result<Vec<u8>, String>>,
    tx2: &tokio::sync::mpsc::Sender<Result<Vec<u8>, String>>,
    item: Result<Vec<u8>, String>,
    termination: &HttpStreamTermination,
) -> Option<(bool, bool)> {
    let first = reserve_http_tee_send(tx1, item.clone(), termination).await;
    if first == HttpTeeSendOutcome::SourceTerminated {
        return None;
    }
    let second = reserve_http_tee_send(tx2, item, termination).await;
    if second == HttpTeeSendOutcome::SourceTerminated {
        return None;
    }
    Some((
        first == HttpTeeSendOutcome::Sent,
        second == HttpTeeSendOutcome::Sent,
    ))
}

async fn both_http_tee_receivers_closed(
    tx1: &tokio::sync::mpsc::Sender<Result<Vec<u8>, String>>,
    tx2: &tokio::sync::mpsc::Sender<Result<Vec<u8>, String>>,
) {
    tx1.closed().await;
    tx2.closed().await;
}

pub(crate) fn prepare_http_stream_tee(
    service: &Arc<HttpStreamService>,
    mut source: HttpTransferredStream,
) -> Result<((BodyRef, BodyRef), HttpTeePump), &'static str> { // SHIELD
    let (tx1, rx1) = tokio::sync::mpsc::channel(HTTP_TEE_BRANCH_CAPACITY);
    let (tx2, rx2) = tokio::sync::mpsc::channel(HTTP_TEE_BRANCH_CAPACITY);
    let reader = source.reader(); // SHIELD
    let Some(id1) = service.register_source(HttpStreamSource::Receiver(rx1), reader) else { // SHIELD
        return Err(HTTP_STREAM_REGISTRATION_CLOSED);
    };
    let Some(id2) = service.register_source(HttpStreamSource::Receiver(rx2), reader) else { // SHIELD
        service.cancel_source(id1);
        return Err(HTTP_STREAM_REGISTRATION_CLOSED);
    };
    let termination = source.termination_handle();
    let service = service.clone(); // SHIELD
    let pump = Box::pin(async move {
        loop {
            let event = asyncrt::select_biased! {
                "closed tee consumers win a tie so the pump cannot read another source item";
                _ = both_http_tee_receivers_closed(&tx1, &tx2) => None,
                event = futures_util::future::poll_fn(|context| source.poll_event(context)) => Some(event),
            };
            let Some(event) = event else {
                break;
            };
            match event {
                HttpTransferredEvent::Chunk(bytes) => {
                    let Some((first, second)) =
                        fan_out_http_tee_item(&tx1, &tx2, Ok(bytes), &termination).await
                    else {
                        break;
                    };
                    if !first && !second {
                        break;
                    }
                }
                HttpTransferredEvent::Error(error) => {
                    if fan_out_http_tee_item(&tx1, &tx2, Err(error), &termination)
                        .await
                        .is_some()
                    {
                        source.finish(HttpStreamTerminationReason::Finished);
                    }
                    break;
                }
                HttpTransferredEvent::End => {
                    source.finish(HttpStreamTerminationReason::Finished);
                    break;
                }
                HttpTransferredEvent::Terminated(_) => break,
            }
        }
        let reason = if service.was_given_up_unread(&[id1, id2]) { // SHIELD
            HttpStreamTerminationReason::Expired // SHIELD
        } else { // SHIELD
            HttpStreamTerminationReason::Cancelled
        };
        if !source.finished { // SHIELD
            source.finish(reason); // SHIELD
        } // SHIELD
        drop_source(source, reason); // SHIELD
        if let Err(error) = HttpStreamService::termination_result(id1, termination.reason()) { // SHIELD
            let _ = futures_util::future::join(tx1.send(Err(error.clone())), tx2.send(Err(error))).await; // SHIELD
        }
    });
    Ok(((id1, id2), pump))
}

pub fn register_body_stream(stream: HttpChunkStream) -> Result<BodyRef, String> { // SHIELD
    http_stream_service()
        .register_source(HttpStreamSource::Stream(stream), Holder::HOST) // SHIELD
        .ok_or_else(|| HTTP_STREAM_REGISTRATION_CLOSED.to_string())
}
