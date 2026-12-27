#![allow(clippy::disallowed_methods)]

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::future::Future;
use std::io::IoSlice;
use std::pin::{pin, Pin};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};
use std::task::Poll;
use std::time::{Duration, Instant};

use prost::bytes::{BufMut, Bytes, BytesMut};
use prost::encoding::{encode_key, encode_varint, encoded_len_varint, WireType};
use prost::Message;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::runtime::Handle;
use tokio::sync::{oneshot, watch, Notify};

use crate::framing::{FRAME_HEADER_LEN, MAX_FRAME_LEN};
use crate::v1::{self, stream_frame::Frame as Kind, StreamCode};
use crate::STREAM_HANDLE_ENGINE_BIT;

pub const MAX_CHUNK: usize = 64 * 1024;
pub const CHUNK_OVERHEAD: i64 = 256;
pub const MESSAGE_OVERHEAD: i64 = 1024;
const MAX_CREDIT: i64 = 16 << 20;
const OVERRUN: i64 = MAX_FRAME_LEN as i64 + MESSAGE_OVERHEAD;
const MAX_TEXT: usize = 32 << 10;
const CONTROL_BATCH: usize = 256 << 10;
const DATA_BATCH: usize = 128 << 10;
const CREDIT_LANES: usize = 64;

const FIELD_STREAM: u32 = 100;
const FIELD_LANE_CREDIT: u32 = 101;
const FIELD_ABORT: u32 = 56;
const FIELD_CANCEL_EGRESS: u32 = 83;
const FIELD_CONSOLE_RECORD: u32 = 105;
const FIELD_CPU_LIMIT_HIT: u32 = 106;
const FIELD_WS_TAKEN: u32 = 107;

static TRACER: OnceLock<fn(sent: bool, payload: &[u8])> = OnceLock::new();

pub fn set_tracer(tracer: fn(sent: bool, payload: &[u8])) {
    let _ = TRACER.set(tracer);
}

type StopListener = Box<dyn Fn(&Owner) + Send + Sync>;

static STOP_LISTENER: OnceLock<StopListener> = OnceLock::new();

pub fn set_stop_listener(listener: StopListener) {
    let _ = STOP_LISTENER.set(listener);
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Line {
    Own,
    Handlers,
}

pub struct Upload<M> {
    pub length: Option<u64>,
    pub name: fn(&mut M, u64) -> bool,
}

#[derive(Clone, Copy, Debug)]
pub struct Spare {
    pub ops: usize,
    pub bytes: i64,
}

#[derive(Clone, Copy, Debug)]
pub struct Limits {
    pub lane_window: i64,
    pub conn_window: i64,
    pub lane_ops: usize,
    pub lane_op_bytes: i64,
    pub conn_ops: usize,
    pub conn_op_bytes: i64,
    pub lane_spare: Spare,
    pub conn_spare: Spare,
    pub overtake: Duration,
    pub streams: usize,
    pub stream_floor: i64,
    pub stream_window: i64,
    pub stream_pool: i64,
    pub unsent_data: i64,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            lane_window: 1 << 20,
            conn_window: 32 << 20,
            lane_ops: 2048,
            lane_op_bytes: 16 << 20,
            conn_ops: 16384,
            conn_op_bytes: 32 << 20,
            lane_spare: Spare {
                ops: 48,
                bytes: 1 << 20,
            },
            conn_spare: Spare {
                ops: 384,
                bytes: 4 << 20,
            },
            overtake: Duration::from_secs(30),
            streams: 2048,
            stream_floor: 16 << 10,
            stream_window: 256 << 10,
            stream_pool: 32 << 20,
            unsent_data: 4 << 20,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Error {
    Closed,
    PeerGone(String),
    Protocol(String),
    TooLarge,
    Misuse(&'static str),
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Closed => f.write_str("engine connection closed"),
            Self::PeerGone(why) => write!(f, "engine connection: peer gone: {why}"),
            Self::Protocol(why) => write!(f, "engine protocol error: {why}"),
            Self::TooLarge => f.write_str("engine message exceeds its size limit"),
            Self::Misuse(why) => f.write_str(why),
        }
    }
}

impl std::error::Error for Error {}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StreamError {
    Ended {
        code: StreamCode,
        message: String,
        remote: bool,
        before_body: bool,
    },
    Conn(Error),
}

impl std::fmt::Display for StreamError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Ended { code, message, .. } => {
                write!(f, "stream ended: {} {message}", code.as_str_name())
            }
            Self::Conn(error) => error.fmt(f),
        }
    }
}

impl std::error::Error for StreamError {}

impl StreamError {
    fn ended(code: StreamCode, message: &str, remote: bool, before_body: bool) -> Self {
        Self::Ended {
            code,
            message: message.to_string(),
            remote,
            before_body,
        }
    }
}

pub fn bounded_error(kind: v1::ErrorKind, message: &str) -> v1::Error {
    let mut end = message.len().min(MAX_TEXT);
    while !message.is_char_boundary(end) {
        end -= 1;
    }
    v1::Error {
        kind: kind as i32,
        message: message[..end].to_string(),
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Owner {
    pub cell: String,
    pub epoch: u64,
    pub req_id: u64,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Class {
    Request,
    Reply,
    Event,
    Flow,
}

fn class_of(field: u32, to_engine: bool) -> Option<Class> {
    let command = matches!(field, 10..=19 | 28 | 30..=36 | 38 | 39 | 50..=55 | 57 | 58);
    let egress = matches!(field, 37 | 70..=82);
    Some(match (command, egress, to_engine) {
        (true, _, true) | (_, true, false) => Class::Request,
        (true, _, false) | (_, true, true) => Class::Reply,
        _ if matches!(field, FIELD_STREAM | FIELD_LANE_CREDIT) => Class::Flow,
        _ if to_engine && field == FIELD_ABORT => Class::Event,
        _ if !to_engine
            && matches!(
                field,
                FIELD_CANCEL_EGRESS
                    | 90..=99
                    | 102..=104
                    | FIELD_CONSOLE_RECORD
                    | FIELD_CPU_LIMIT_HIT
                    | FIELD_WS_TAKEN
            ) =>
        {
            Class::Event
        }
        _ => return None,
    })
}

fn limit_of(field: u32) -> usize {
    match field {
        17..=19 | 37 | 50 | 51 | 71..=82 | 95 => MAX_FRAME_LEN,
        15 | 92 => 1 << 20,
        FIELD_CANCEL_EGRESS | FIELD_WS_TAKEN => 2 << 10,
        FIELD_CONSOLE_RECORD | FIELD_CPU_LIMIT_HIT => 16 << 10,
        _ => 64 << 10,
    }
}

pub trait Envelope: Message + Default + 'static {
    #[doc(hidden)]
    const TO_ENGINE: bool;
    #[doc(hidden)]
    fn ids(&self) -> (u64, u64);
    fn owner(&self) -> Owner;
    #[doc(hidden)]
    fn set_owner(&mut self, owner: Owner);
    #[doc(hidden)]
    fn flow(self) -> Option<Flow>;
    #[doc(hidden)]
    fn abort_target(&self) -> Option<(Option<v1::abort::Target>, i32)>;
}

#[doc(hidden)]
pub enum Flow {
    Stream(v1::StreamFrame),
    Credit(v1::LaneCredit),
}

macro_rules! envelope {
    ($type:ident, $msg:ident, $to_engine:expr, $abort:expr) => {
        impl Envelope for v1::$type {
            const TO_ENGINE: bool = $to_engine;
            fn ids(&self) -> (u64, u64) {
                (self.seq, self.op)
            }
            fn owner(&self) -> Owner {
                Owner {
                    cell: self.cell.clone(),
                    epoch: self.epoch,
                    req_id: self.req_id,
                }
            }
            fn set_owner(&mut self, owner: Owner) {
                self.cell = owner.cell;
                self.epoch = owner.epoch;
                self.req_id = owner.req_id;
            }
            fn flow(self) -> Option<Flow> {
                match self.msg {
                    Some(v1::$msg::Msg::Stream(frame)) => Some(Flow::Stream(frame)),
                    Some(v1::$msg::Msg::LaneCredit(credit)) => Some(Flow::Credit(credit)),
                    _ => None,
                }
            }
            fn abort_target(&self) -> Option<(Option<v1::abort::Target>, i32)> {
                #[allow(clippy::redundant_closure_call)]
                ($abort)(&self.msg)
            }
        }
    };
}

envelope!(ToEngine, to_engine, true, |msg: &Option<
    v1::to_engine::Msg,
>| match msg {
    Some(v1::to_engine::Msg::Abort(abort)) => Some((abort.target, abort.reason)),
    _ => None,
});
envelope!(FromEngine, from_engine, false, |msg: &Option<
    v1::from_engine::Msg,
>| match msg {
    Some(v1::from_engine::Msg::CancelEgress(cancel)) => Some((
        Some(v1::abort::Target::TargetOp(cancel.target_op)),
        v1::AbortReason::CallerAborted as i32,
    )),
    _ => None,
});

pub trait Side: Send + Sync + 'static {
    type Out: Envelope;
    type In: Envelope;
    #[doc(hidden)]
    const BIT: u64;
}

pub struct EngineSide;
impl Side for EngineSide {
    type Out = v1::FromEngine;
    type In = v1::ToEngine;
    const BIT: u64 = STREAM_HANDLE_ENGINE_BIT;
}

pub struct NodeSide;
impl Side for NodeSide {
    type Out = v1::ToEngine;
    type In = v1::FromEngine;
    const BIT: u64 = 0;
}

struct Frame {
    head: BytesMut,
    body: Bytes,
}

const SEQ_AT: usize = FRAME_HEADER_LEN + 1;
const OP_AT: usize = SEQ_AT + 9;

impl Frame {
    fn start(size: usize, with_op: bool) -> BytesMut {
        let mut head = BytesMut::with_capacity(size + 22);
        head.put_u32(0);
        encode_key(1, WireType::SixtyFourBit, &mut head);
        head.put_u64_le(0);
        if with_op {
            encode_key(5, WireType::SixtyFourBit, &mut head);
            head.put_u64_le(0);
        }
        head
    }

    fn measure<M: Message>(message: &M, with_op: bool) -> Result<usize, Error> {
        let size = 9 + usize::from(with_op) * 9 + message.encoded_len();
        if size > MAX_FRAME_LEN {
            return Err(Error::TooLarge);
        }
        Ok(size)
    }

    fn message<M: Message>(message: &M, with_op: bool) -> Self {
        let mut head = Self::start(message.encoded_len(), with_op);
        message.encode_raw(&mut head);
        Self {
            head,
            body: Bytes::new(),
        }
    }

    fn stream(owner: Owner, handle: u64, kind: Kind) -> Self {
        let mut envelope = v1::ToEngine {
            msg: Some(v1::to_engine::Msg::Stream(v1::StreamFrame {
                handle,
                frame: Some(kind),
            })),
            ..Default::default()
        };
        envelope.set_owner(owner);
        let mut head = Self::start(envelope.encoded_len(), false);
        envelope.encode_raw(&mut head);
        Self {
            head,
            body: Bytes::new(),
        }
    }

    fn data(handle: u64, seq: u64, body: Bytes, ticket: Option<&v1::Ticket>) -> Self {
        let field = |len: usize| 1 + encoded_len_varint(len as u64) + len;
        let mut inner = 1 + encoded_len_varint(seq) + field(body.len());
        if let Some(ticket) = ticket {
            inner += field(ticket.encoded_len());
        }
        let frame = 1 + encoded_len_varint(handle) + field(inner);
        let mut head = Self::start(160, false);
        encode_key(FIELD_STREAM, WireType::LengthDelimited, &mut head);
        encode_varint(frame as u64, &mut head);
        encode_key(1, WireType::Varint, &mut head);
        encode_varint(handle, &mut head);
        encode_key(3, WireType::LengthDelimited, &mut head);
        encode_varint(inner as u64, &mut head);
        encode_key(1, WireType::Varint, &mut head);
        encode_varint(seq, &mut head);
        if let Some(ticket) = ticket {
            encode_key(4, WireType::LengthDelimited, &mut head);
            encode_varint(ticket.encoded_len() as u64, &mut head);
            ticket.encode_raw(&mut head);
        }
        encode_key(3, WireType::LengthDelimited, &mut head);
        encode_varint(body.len() as u64, &mut head);
        Self { head, body }
    }

    fn payload(&self) -> usize {
        self.head.len() - FRAME_HEADER_LEN + self.body.len()
    }

    fn stamp(&mut self, seq: u64) {
        let len = self.payload() as u32;
        self.head[..FRAME_HEADER_LEN].copy_from_slice(&len.to_be_bytes());
        self.head[SEQ_AT..SEQ_AT + 8].copy_from_slice(&seq.to_le_bytes());
    }

    fn stamp_op(&mut self, op: u64) {
        self.head[OP_AT..OP_AT + 8].copy_from_slice(&op.to_le_bytes());
    }
}

#[derive(Clone, PartialEq, prost::Message)]
struct Head {
    #[prost(fixed64, tag = "1")]
    seq: u64,
    #[prost(string, tag = "2")]
    cell: String,
    #[prost(uint64, tag = "3")]
    epoch: u64,
    #[prost(uint64, tag = "4")]
    req_id: u64,
    #[prost(fixed64, tag = "5")]
    op: u64,
}

fn field_of(mut payload: &[u8]) -> Result<u32, Error> {
    let broken = |_| Error::Protocol("malformed envelope".to_string());
    while !payload.is_empty() {
        let (field, wire) = prost::encoding::decode_key(&mut payload).map_err(broken)?;
        if field > 5 {
            return Ok(field);
        }
        prost::encoding::skip_field(wire, field, &mut payload, Default::default())
            .map_err(broken)?;
    }
    Err(Error::Protocol("empty envelope".to_string()))
}

struct Gate {
    max_n: usize,
    max_bytes: i64,
    whole: bool,
    overtake: Duration,
    n: usize,
    bytes: i64,
    waiters: VecDeque<Waiter>,
}

struct Waiter {
    bytes: i64,
    sender: oneshot::Sender<()>,
    cell: String,
    since: Instant,
}

impl Gate {
    fn new(max_n: usize, max_bytes: i64) -> Self {
        Self {
            max_n,
            max_bytes,
            whole: false,
            overtake: Duration::ZERO,
            n: 0,
            bytes: 0,
            waiters: VecDeque::new(),
        }
    }

    fn for_handlers(max_n: usize, max_bytes: i64, spare: Spare, overtake: Duration) -> Self {
        let max_bytes = (max_bytes - spare.bytes).max(1);
        Self {
            whole: true,
            overtake,
            ..Self::new(max_n.saturating_sub(spare.ops).max(1), max_bytes)
        }
    }

    fn passable(&self, waiter: &Waiter, now: Instant) -> bool {
        !self.overtake.is_zero()
            && self.n < self.max_n
            && now.saturating_duration_since(waiter.since) < self.overtake
    }

    fn may_go_ahead(&self, cell: &str, now: Instant) -> bool {
        let mut waiting = self
            .waiters
            .iter()
            .filter(|waiter| !waiter.sender.is_closed());
        let Some(first) = waiting.next() else {
            return true;
        };
        self.passable(first, now)
            && (cell.is_empty() || first.cell != cell && waiting.all(|waiter| waiter.cell != cell))
    }

    fn take(&mut self, bytes: i64) {
        self.n += 1;
        self.bytes += bytes;
    }

    fn open(&self, bytes: i64) -> bool {
        if self.whole && self.n > 0 && self.bytes + bytes > self.max_bytes {
            return false;
        }
        self.n < self.max_n && self.bytes < self.max_bytes
    }

    fn release(&mut self, bytes: i64) {
        self.n -= 1;
        self.give_back(bytes);
    }

    fn give_back(&mut self, bytes: i64) {
        self.bytes -= bytes;
        self.admit(Instant::now());
    }

    fn admit(&mut self, now: Instant) {
        let mut held: Vec<String> = Vec::new();
        let mut kept = VecDeque::with_capacity(self.waiters.len());
        while let Some(waiter) = self.waiters.pop_front() {
            if waiter.sender.is_closed() {
                continue;
            }
            if !held.contains(&waiter.cell) && self.open(waiter.bytes) {
                let bytes = waiter.bytes;
                if waiter.sender.send(()).is_ok() {
                    self.take(bytes);
                }
                continue;
            }
            if !self.passable(&waiter, now) {
                kept.push_back(waiter);
                kept.append(&mut self.waiters);
                break;
            }
            if !waiter.cell.is_empty() && !held.contains(&waiter.cell) {
                held.push(waiter.cell.clone());
            }
            kept.push_back(waiter);
        }
        self.waiters = kept;
    }

    fn idle(&self) -> bool {
        self.n == 0 && self.bytes == 0 && self.waiters.is_empty()
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Which {
    LaneHandlers,
    Handlers,
    LaneOps,
    LaneWindow,
    Ops,
    Window,
    Unsent,
    Streams,
}

struct Reservation<'a> {
    core: &'a Core,
    cell: &'a str,
    bytes: i64,
    taken: Vec<Which>,
    waiting: Option<(Which, oneshot::Receiver<()>)>,
}

impl<'a> Reservation<'a> {
    fn new(core: &'a Core, cell: &'a str, bytes: i64) -> Self {
        Self {
            core,
            cell,
            bytes,
            taken: Vec::with_capacity(4),
            waiting: None,
        }
    }

    async fn take(&mut self, which: Which) -> Result<(), Error> {
        {
            let mut state = self.core.lock();
            if let Some(error) = &state.error {
                return Err(error.clone());
            }
            let gate = state.gate(which, self.cell, &self.core.limits);
            let now = Instant::now();
            if gate.may_go_ahead(self.cell, now) && gate.open(self.bytes) {
                gate.take(self.bytes);
                self.taken.push(which);
                return Ok(());
            }
            let (sender, receiver) = oneshot::channel();
            gate.waiters.push_back(Waiter {
                bytes: self.bytes,
                sender,
                cell: self.cell.to_string(),
                since: now,
            });
            self.waiting = Some((which, receiver));
        }
        let Some((_, receiver)) = &mut self.waiting else {
            return Err(Error::Closed);
        };
        let granted = receiver.await;
        self.waiting = None;
        match granted {
            Ok(()) => {
                self.taken.push(which);
                Ok(())
            }
            Err(_) => Err(self.core.error()),
        }
    }

    fn shrink(&mut self, over: i64) {
        self.bytes -= over;
        let mut state = self.core.lock();
        for which in &self.taken {
            state
                .gate(*which, self.cell, &self.core.limits)
                .give_back(over);
        }
    }

    fn keep(mut self, state: &mut State) {
        for which in std::mem::take(&mut self.taken) {
            if matches!(which, Which::LaneWindow | Which::Window) {
                state.gate(which, self.cell, &self.core.limits).n -= 1;
            }
        }
    }
}

impl Drop for Reservation<'_> {
    fn drop(&mut self) {
        let mut left = None;
        if let Some((which, mut receiver)) = self.waiting.take() {
            receiver.close();
            if receiver.try_recv().is_ok() {
                self.taken.push(which);
            } else {
                left = Some(which);
            }
        }
        if self.taken.is_empty() && left.is_none() {
            return;
        }
        let mut state = self.core.lock();
        if state.error.is_some() {
            return;
        }
        for which in &self.taken {
            state
                .gate(*which, self.cell, &self.core.limits)
                .release(self.bytes);
        }
        if let Some(which) = left {
            state.gate(which, self.cell, &self.core.limits).give_back(0);
        }
        state.drop_lane_out(self.cell);
    }
}

struct LaneOut {
    window: Gate,
    ops: Gate,
    handlers: Gate,
}

#[derive(Default)]
struct LaneIn {
    queue: VecDeque<Delivery>,
    running: bool,
    used: i64,
    owed: i64,
    ops: usize,
    op_bytes: i64,
}

type Reply = Box<dyn FnOnce(Result<Bytes, Error>) + Send>;

struct PendingOp {
    field: u32,
    owner: Owner,
    bytes: i64,
    handler: bool,
    done: Reply,
}

struct InboundOp {
    field: u32,
    owner: Owner,
    bytes: i64,
    abort: watch::Sender<Option<v1::AbortReason>>,
}

enum Delivery {
    Message {
        payload: Bytes,
        charge: i64,
        op: Option<u64>,
        aborted: Option<watch::Receiver<Option<v1::AbortReason>>>,
    },
    Reply {
        payload: Bytes,
        charge: i64,
        done: Reply,
    },
    Failed(Reply, Error),
}

enum Control {
    Frame(Frame),
    Open(u64, Frame),
    Reset(u64, Frame),
    Credit(u64),
    Transfer(u64),
    Done(u64),
    LaneCredit,
}

enum Unsent {
    Chunk(Frame),
    End(Frame),
}

struct Sender {
    opened: bool,
    credit: i64,
    out: VecDeque<Unsent>,
    ready: bool,
    terminal: bool,
    reset: bool,
    sent: u64,
    reader_waits_at: Arc<AtomicU64>,
    error: Arc<OnceLock<StreamError>>,
    cancelled: Option<StreamCode>,
    reader: Owner,
    wake: Arc<Notify>,
    gone: Arc<Notify>,
    bound: bool,
}

impl Sender {
    fn unbind(&mut self, streams: &mut Gate) {
        if std::mem::take(&mut self.bound) {
            streams.release(0);
        }
    }
}

struct Receiver {
    owner: Owner,
    length: Option<u64>,
    claimed: bool,
    accepted: bool,
    window: i64,
    credit: i64,
    seq: u64,
    received: u64,
    buffer: VecDeque<(Bytes, Option<v1::Ticket>)>,
    buffered: i64,
    held: i64,
    owed: i64,
    granting: bool,
    waits: bool,
    waits_told: Option<u64>,
    moving: bool,
    cancelled: bool,
    terminal: bool,
    end: Option<StreamError>,
    over: Arc<OnceLock<Option<StreamError>>>,
    finished: bool,
    wake: Arc<Notify>,
    bound: bool,
}

struct State {
    error: Option<Error>,
    control: VecDeque<Control>,
    lanes_out: HashMap<String, LaneOut>,
    window: Gate,
    ops: Gate,
    handlers: Gate,
    unsent: Gate,
    last_op: u64,
    pending: BTreeMap<u64, PendingOp>,
    lanes_in: HashMap<String, LaneIn>,
    running: usize,
    in_window: i64,
    in_ops: HashMap<u64, InboundOp>,
    in_op_bytes: i64,
    last_in_op: u64,
    returns: Vec<String>,
    return_sum: i64,
    returning: bool,
    senders: HashMap<u64, Sender>,
    receivers: HashMap<u64, Receiver>,
    streams: Gate,
    bound_receivers: usize,
    last_send: u64,
    last_recv: u64,
    ready: VecDeque<u64>,
    pool: i64,
    pool_short: bool,
    buffered: i64,
}

struct Core {
    limits: Limits,
    bit: u64,
    state: Mutex<State>,
    wake: Notify,
    failed: watch::Sender<bool>,
    drained: Notify,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Usage {
    pub messages: i64,
    pub stream_data: i64,
    pub ops_out: usize,
    pub ops_in: usize,
    pub streams: usize,
    pub unsent: i64,
    pub pool: i64,
}

fn violation<T>(why: &str) -> Result<T, Error> {
    Err(Error::Protocol(why.to_string()))
}

impl State {
    fn lane_out(&mut self, cell: &str, limits: &Limits) -> &mut LaneOut {
        self.lanes_out
            .entry(cell.to_string())
            .or_insert_with(|| LaneOut {
                window: Gate::new(usize::MAX, limits.lane_window),
                ops: Gate::new(limits.lane_ops, limits.lane_op_bytes),
                handlers: Gate::for_handlers(
                    limits.lane_ops,
                    limits.lane_op_bytes,
                    limits.lane_spare,
                    limits.overtake,
                ),
            })
    }

    fn gate(&mut self, which: Which, cell: &str, limits: &Limits) -> &mut Gate {
        match which {
            Which::LaneHandlers => &mut self.lane_out(cell, limits).handlers,
            Which::Handlers => &mut self.handlers,
            Which::LaneOps => &mut self.lane_out(cell, limits).ops,
            Which::LaneWindow => &mut self.lane_out(cell, limits).window,
            Which::Ops => &mut self.ops,
            Which::Window => &mut self.window,
            Which::Unsent => &mut self.unsent,
            Which::Streams => &mut self.streams,
        }
    }

    fn drop_lane_out(&mut self, cell: &str) {
        if let Some(lane) = self.lanes_out.get(cell) {
            if lane.handlers.idle() && lane.ops.idle() && lane.window.idle() {
                self.lanes_out.remove(cell);
            }
        }
    }

    fn drop_lane_in(&mut self, cell: &str) {
        if let Some(lane) = self.lanes_in.get(cell) {
            if !lane.running && lane.used == 0 && lane.ops == 0 && lane.queue.is_empty() {
                self.lanes_in.remove(cell);
            }
        }
    }

    fn schedule(&mut self, handle: u64) {
        if let Some(s) = self.senders.get_mut(&handle) {
            if s.opened && !s.ready && !s.out.is_empty() {
                s.ready = true;
                self.ready.push_back(handle);
            }
        }
    }

    fn stop_sender(&mut self, handle: u64, error: StreamError) {
        let Some(s) = self.senders.get_mut(&handle) else {
            return;
        };
        let _ = s.error.set(error);
        s.wake.notify_one();
        for unsent in std::mem::take(&mut s.out) {
            if let Unsent::Chunk(frame) = unsent {
                self.unsent
                    .release(frame.body.len() as i64 + CHUNK_OVERHEAD);
            }
        }
    }

    fn reset(&mut self, handle: u64, code: StreamCode, text: &str, error: StreamError) {
        match self.senders.get_mut(&handle) {
            Some(s) if !s.terminal && !s.reset => s.reset = true,
            _ => return,
        }
        self.stop_sender(handle, error);
        let reset = Kind::Reset(v1::StreamReset {
            code: code as i32,
            message: bounded_error(v1::ErrorKind::Unspecified, text).message,
        });
        let frame = Frame::stream(Owner::default(), handle, reset);
        self.control.push_back(Control::Reset(handle, frame));
    }

    fn grant(&mut self, handle: u64) {
        if let Some(r) = self.receivers.get_mut(&handle) {
            if !r.granting {
                r.granting = true;
                self.control.push_back(Control::Credit(handle));
            }
        }
    }

    fn accept(&mut self, handle: u64, limits: &Limits) {
        if let Some(r) = self.receivers.get_mut(&handle) {
            if !r.accepted && !r.cancelled {
                r.accepted = true;
                if std::mem::take(&mut r.bound) {
                    self.bound_receivers -= 1;
                }
                if !r.terminal {
                    r.window = limits.stream_floor;
                    r.owed = limits.stream_floor;
                    self.grant(handle);
                }
            }
        }
    }

    fn release(&mut self, handle: u64, charge: i64, limits: &Limits) {
        self.buffered -= charge;
        let Some(r) = self.receivers.get_mut(&handle) else {
            return;
        };
        r.held -= charge;
        if !r.cancelled && !r.terminal {
            r.owed += charge;
            if r.owed >= r.window / 2 {
                if self.pool_short && self.pool >= limits.stream_pool / 4 {
                    self.pool_short = false;
                }
                let used_up = r.credit < limits.stream_floor / 2 && !r.granting;
                let grow = if used_up { r.window.min(limits.stream_window - r.window) } else { 0 };
                if grow > 0 && !self.pool_short && self.pool >= grow {
                    self.pool -= grow;
                    r.window += grow;
                    r.owed += grow;
                } else if grow > 0 || self.pool_short {
                    self.pool_short = true;
                    let back = r.owed.min(r.window - limits.stream_floor);
                    self.pool += back;
                    r.window -= back;
                    r.owed -= back;
                }
            }
            if r.owed >= r.window / 2 {
                self.grant(handle);
            }
        }
        self.finish(handle, limits);
    }

    fn finish(&mut self, handle: u64, limits: &Limits) {
        let Some(r) = self.receivers.get_mut(&handle) else {
            return;
        };
        if r.finished || !r.claimed || !r.terminal || r.buffered > 0 || r.held > 0 {
            return;
        }
        r.finished = true;
        let _ = r.over.set(r.end.clone());
        self.pool += (r.window - limits.stream_floor).max(0);
        self.control.push_back(Control::Done(handle));
    }

    fn cancel(&mut self, handle: u64, code: StreamCode, limits: &Limits) {
        let Some(r) = self.receivers.get_mut(&handle) else {
            return;
        };
        if r.cancelled || r.finished {
            return;
        }
        r.cancelled = true;
        if std::mem::take(&mut r.bound) {
            self.bound_receivers -= 1;
        }
        r.buffer.clear();
        self.buffered -= std::mem::take(&mut r.buffered);
        r.wake.notify_one();
        if !r.terminal {
            let cancel = Kind::Cancel(v1::StreamCancel {
                code: code as i32,
                message: String::new(),
            });
            let frame = Frame::stream(Owner::default(), handle, cancel);
            self.control.push_back(Control::Frame(frame));
        }
        self.finish(handle, limits);
    }

    fn next_batch(&mut self, batch: &mut Vec<Frame>) {
        let mut size = 0;
        while size < CONTROL_BATCH {
            let Some(control) = self.control.pop_front() else {
                break;
            };
            if let Some(frame) = self.build(control) {
                size += frame.payload();
                batch.push(frame);
            }
        }
        size = 0;
        while size < DATA_BATCH {
            let Some(handle) = self.ready.pop_front() else {
                break;
            };
            let Some(s) = self.senders.get_mut(&handle) else {
                continue;
            };
            s.ready = false;
            let frame = match s.out.pop_front() {
                None => continue,
                Some(Unsent::End(frame)) => {
                    s.terminal = true;
                    s.unbind(&mut self.streams);
                    frame
                }
                Some(Unsent::Chunk(frame)) => {
                    self.unsent
                        .release(frame.body.len() as i64 + CHUNK_OVERHEAD);
                    frame
                }
            };
            self.schedule(handle);
            size += frame.payload();
            batch.push(frame);
        }
    }

    fn build(&mut self, control: Control) -> Option<Frame> {
        match control {
            Control::Frame(frame) => Some(frame),
            Control::Open(handle, frame) => {
                if let Some(s) = self.senders.get_mut(&handle) {
                    s.opened = true;
                }
                self.schedule(handle);
                Some(frame)
            }
            Control::Reset(handle, frame) => {
                if let Some(s) = self.senders.get_mut(&handle) {
                    s.terminal = true;
                    s.unbind(&mut self.streams);
                }
                Some(frame)
            }
            Control::Credit(handle) => {
                let r = self.receivers.get_mut(&handle)?;
                r.granting = false;
                let waits = std::mem::take(&mut r.waits) && r.buffer.is_empty();
                if r.terminal || r.cancelled || r.owed == 0 && !waits {
                    return None;
                }
                let bytes = std::mem::take(&mut r.owed);
                r.credit += bytes;
                let reader_waits_at = waits.then_some(r.received);
                if waits {
                    r.waits_told = reader_waits_at;
                }
                let credit = v1::StreamCredit {
                    bytes: bytes as u32,
                    reader_waits_at,
                };
                Some(Frame::stream(
                    Owner::default(),
                    handle,
                    Kind::Credit(credit),
                ))
            }
            Control::Transfer(handle) => {
                let r = self.receivers.get_mut(&handle)?;
                r.moving = false;
                if r.finished {
                    return None;
                }
                let transfer = v1::StreamTransfer {
                    cell: r.owner.cell.clone(),
                    epoch: r.owner.epoch,
                    req_id: r.owner.req_id,
                };
                let kind = Kind::Transfer(transfer);
                Some(Frame::stream(Owner::default(), handle, kind))
            }
            Control::Done(handle) => {
                if self.receivers.remove(&handle).is_some_and(|r| r.bound) {
                    self.bound_receivers -= 1;
                }
                let done = Kind::Done(v1::StreamDone {});
                Some(Frame::stream(Owner::default(), handle, done))
            }
            Control::LaneCredit => {
                self.returning = false;
                let mut credit = v1::LaneCredit::default();
                let rest = self.returns.split_off(self.returns.len().min(1024));
                for cell in std::mem::replace(&mut self.returns, rest) {
                    if let Some(lane) = self.lanes_in.get_mut(&cell) {
                        let bytes = std::mem::take(&mut lane.owed);
                        lane.used -= bytes;
                        self.in_window -= bytes;
                        self.return_sum -= bytes;
                        self.drop_lane_in(&cell);
                        credit.lanes.push(v1::LaneReturn {
                            cell,
                            bytes: bytes as u64,
                        });
                    }
                }
                let envelope = v1::ToEngine {
                    msg: Some(v1::to_engine::Msg::LaneCredit(credit)),
                    ..Default::default()
                };
                Some(Frame::message(&envelope, false))
            }
        }
    }
}

#[cfg(not(test))]
fn before_a_hold() {}

impl Core {
    fn lock(&self) -> MutexGuard<'_, State> {
        before_a_hold();
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn error(&self) -> Error {
        self.lock().error.clone().unwrap_or(Error::Closed)
    }

    fn nudge(&self, state: &State) {
        if !state.control.is_empty() || !state.ready.is_empty() {
            self.wake.notify_one();
        }
    }

    fn push(&self, state: &mut State, control: Control) {
        state.control.push_back(control);
        self.wake.notify_one();
    }
}

pub struct Conn<S: Side> {
    core: Arc<Core>,
    hooks: Arc<Hooks<S>>,
}

impl<S: Side> Clone for Conn<S> {
    fn clone(&self) -> Self {
        Self {
            core: self.core.clone(),
            hooks: self.hooks.clone(),
        }
    }
}

type Handled = Pin<Box<dyn Future<Output = ()> + Send>>;

type Orphan<S> = Box<dyn Fn(&Conn<S>, <S as Side>::In) + Send + Sync>;

struct Hooks<S: Side> {
    runtime: Handle,
    handle: Box<dyn Fn(Incoming<S>) -> Handled + Send + Sync>,
    orphan: Orphan<S>,
}

pub struct Incoming<S: Side> {
    pub conn: Conn<S>,
    pub message: S::In,
    pub responder: Option<Responder<S>>,
}

pub struct Responder<S: Side> {
    conn: Conn<S>,
    op: u64,
    answered: bool,
    aborted: watch::Receiver<Option<v1::AbortReason>>,
}

impl<S: Side> Responder<S> {
    pub async fn reply(self, message: S::Out) -> Result<(), Error> {
        self.reply_with(message, None).await.map(drop)
    }

    pub async fn reply_with(
        mut self,
        message: S::Out,
        upload: Option<Upload<S::Out>>,
    ) -> Result<Option<SendStream>, Error> {
        if message.owner() != Owner::default() {
            return Err(Error::Misuse("a reply takes its owner from the request"));
        }
        self.answered = true;
        let sent = self.conn.reply(self.op, message, upload).await;
        if matches!(sent, Err(Error::TooLarge | Error::Misuse(_))) {
            self.answered = false;
        }
        sent
    }

    pub fn op(&self) -> u64 {
        self.op
    }

    pub fn abort_signal(&self) -> AbortSignal {
        AbortSignal(self.aborted.clone())
    }
}

impl<S: Side> Drop for Responder<S> {
    fn drop(&mut self) {
        if self.answered || self.conn.error().is_some() {
            return;
        }
        let (conn, op) = (self.conn.clone(), self.op);
        let runtime = conn.hooks.runtime.clone();
        runtime.spawn(async move { conn.reply_dropped(op).await });
    }
}

#[derive(Clone)]
pub struct AbortSignal(watch::Receiver<Option<v1::AbortReason>>);

impl AbortSignal {
    pub async fn aborted(&mut self) -> v1::AbortReason {
        if let Ok(reason) = self.0.wait_for(Option::is_some).await {
            if let Some(reason) = *reason {
                return reason;
            }
        }
        std::future::pending().await
    }
}

impl<S: Side> Conn<S> {
    pub fn new<R, W, F, Fut, O>(
        reader: R,
        writer: W,
        first: Option<Bytes>,
        limits: Limits,
        handle: F,
        orphan: O,
    ) -> Self
    where
        R: AsyncRead + Send + Unpin + 'static,
        W: AsyncWrite + Send + Unpin + 'static,
        F: Fn(Incoming<S>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = ()> + Send + 'static,
        O: Fn(&Conn<S>, S::In) + Send + Sync + 'static,
    {
        let state = State {
            error: None,
            control: VecDeque::new(),
            lanes_out: HashMap::new(),
            window: Gate::new(usize::MAX, limits.conn_window),
            ops: Gate::new(limits.conn_ops, limits.conn_op_bytes),
            handlers: Gate::for_handlers(
                limits.conn_ops,
                limits.conn_op_bytes,
                limits.conn_spare,
                limits.overtake,
            ),
            unsent: Gate::new(usize::MAX, limits.unsent_data),
            last_op: 0,
            pending: BTreeMap::new(),
            lanes_in: HashMap::new(),
            running: 0,
            in_window: 0,
            in_ops: HashMap::new(),
            in_op_bytes: 0,
            last_in_op: 0,
            returns: Vec::new(),
            return_sum: 0,
            returning: false,
            senders: HashMap::new(),
            receivers: HashMap::new(),
            streams: Gate::new(limits.streams, i64::MAX),
            bound_receivers: 0,
            last_send: 0,
            last_recv: 0,
            ready: VecDeque::new(),
            pool: limits.stream_pool,
            pool_short: false,
            buffered: 0,
        };
        let conn = Self {
            core: Arc::new(Core {
                limits,
                bit: S::BIT,
                state: Mutex::new(state),
                wake: Notify::new(),
                failed: watch::Sender::new(false),
                drained: Notify::new(),
            }),
            hooks: Arc::new(Hooks {
                runtime: Handle::current(),
                handle: Box::new(move |incoming| Box::pin(handle(incoming))),
                orphan: Box::new(orphan),
            }),
        };
        let mut next = 1;
        if let Some(first) = first {
            next = 2;
            if let Err(error) = conn.receive(first, 1) {
                conn.fail(error);
            }
        }
        tokio::spawn(conn.clone().read(reader, next));
        tokio::spawn(conn.clone().write(writer));
        conn
    }

    pub fn on_thread<F, Fut, O>(
        socket: std::os::unix::net::UnixStream,
        first: Option<Bytes>,
        limits: Limits,
        handle: F,
        orphan: O,
    ) -> std::io::Result<(Self, std::thread::JoinHandle<Error>)>
    where
        F: Fn(Incoming<S>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = ()> + Send + 'static,
        O: Fn(&Conn<S>, S::In) + Send + Sync + 'static,
    {
        socket.set_nonblocking(true)?;
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_io()
            .build()?;
        let conn = {
            let _context = runtime.enter();
            let (reader, writer) = tokio::net::UnixStream::from_std(socket)?.into_split();
            Self::new(reader, writer, first, limits, handle, orphan)
        };
        let served = conn.clone();
        let thread = std::thread::Builder::new()
            .name("engine-conn".to_string())
            .spawn(move || {
                runtime.block_on(async {
                    let error = served.failed().await;
                    served.drained().await;
                    error
                })
            })?;
        Ok((conn, thread))
    }

    async fn drained(&self) {
        loop {
            let drained = self.core.drained.notified();
            let mut drained = pin!(drained);
            drained.as_mut().enable();
            if self.core.lock().running == 0 {
                return;
            }
            drained.await;
        }
    }

    pub fn close(&self) {
        self.fail(Error::Closed);
    }

    pub fn error(&self) -> Option<Error> {
        self.core.lock().error.clone()
    }

    pub async fn failed(&self) -> Error {
        let _ = self
            .core
            .failed
            .subscribe()
            .wait_for(|failed| *failed)
            .await;
        self.core.error()
    }

    pub fn usage(&self) -> Usage {
        let state = self.core.lock();
        Usage {
            messages: state.in_window,
            stream_data: state.buffered,
            ops_out: state.pending.len(),
            ops_in: state.in_ops.len(),
            streams: state.senders.len() + state.receivers.len(),
            unsent: state.unsent.bytes,
            pool: state.pool,
        }
    }

    fn fail(&self, error: Error) {
        let mut state = self.core.lock();
        if state.error.is_some() {
            return;
        }
        state.error = Some(error.clone());
        state.control.clear();
        state.ready.clear();
        state.lanes_out.clear();
        state.window.waiters.clear();
        state.ops.waiters.clear();
        state.handlers.waiters.clear();
        state.unsent.waiters.clear();
        state.streams.waiters.clear();
        for (_, s) in state.senders.drain() {
            let _ = s.error.set(StreamError::Conn(error.clone()));
            s.wake.notify_one();
            s.gone.notify_one();
        }
        for (_, r) in state.receivers.drain() {
            r.wake.notify_one();
        }
        state.buffered = 0;
        for (_, op) in std::mem::take(&mut state.pending) {
            let failed = Delivery::Failed(op.done, error.clone());
            self.deliver(&mut state, op.owner.cell, failed);
        }
        state.in_ops.clear();
        self.core.failed.send_replace(true);
        self.core.wake.notify_one();
    }

    fn charge(message: &S::Out, want: Class) -> Result<i64, Error> {
        if message.ids() != (0, 0) {
            return Err(Error::Misuse("the connection sets seq and op"));
        }
        Ok(Frame::measure(message, want != Class::Event)? as i64 + MESSAGE_OVERHEAD)
    }

    fn encode(message: &S::Out, want: Class) -> Result<(Frame, u32), Error> {
        let frame = Frame::message(message, want != Class::Event);
        let field = field_of(&frame.head[FRAME_HEADER_LEN..])?;
        if class_of(field, S::Out::TO_ENGINE) != Some(want) {
            return Err(Error::Misuse(
                "this kind of message cannot be sent this way",
            ));
        }
        if !S::Out::TO_ENGINE && frame.payload() > limit_of(field) {
            return Err(Error::TooLarge);
        }
        Ok((frame, field))
    }

    pub async fn call(&self, message: S::Out) -> Result<S::In, Error> {
        let (_, reply) = self.start(message).await?;
        reply.await
    }

    pub async fn start(
        &self,
        message: S::Out,
    ) -> Result<
        (
            u64,
            impl Future<Output = Result<S::In, Error>> + Send + 'static,
        ),
        Error,
    > {
        self.start_in(Line::Own, message).await
    }

    pub async fn start_in(
        &self,
        line: Line,
        message: S::Out,
    ) -> Result<
        (
            u64,
            impl Future<Output = Result<S::In, Error>> + Send + 'static,
        ),
        Error,
    > {
        let (op, reply, _) = self.start_with(line, message, None).await?;
        Ok((op, reply))
    }

    pub async fn start_with(
        &self,
        line: Line,
        mut message: S::Out,
        upload: Option<Upload<S::Out>>,
    ) -> Result<
        (
            u64,
            impl Future<Output = Result<S::In, Error>> + Send + 'static,
            Option<SendStream>,
        ),
        Error,
    > {
        Self::name_longest(&mut message, &upload)?;
        let bytes = Self::charge(&message, Class::Request)?;
        let owner = message.owner();
        let mut room = Reservation::new(&self.core, &owner.cell, bytes);
        let handler = line == Line::Handlers;
        if handler {
            room.take(Which::LaneHandlers).await?;
            room.take(Which::Handlers).await?;
        }
        room.take(Which::LaneOps).await?;
        room.take(Which::Ops).await?;
        let mut window = Reservation::new(&self.core, &owner.cell, bytes);
        window.take(Which::LaneWindow).await?;
        window.take(Which::Window).await?;
        let stream = self.name_stream(&mut message, upload, &mut window).await?;
        let (mut frame, field) = Self::encode(&message, Class::Request)?;
        drop(message);
        let (sender, receiver) = oneshot::channel();
        let conn = self.clone();
        let done: Reply = Box::new(move |reply| {
            let reply = reply.and_then(|payload| conn.decode(payload));
            if let Err(Ok(late)) = sender.send(reply) {
                (conn.hooks.orphan)(&conn, late);
            }
        });
        let op = {
            let mut state = self.core.lock();
            if let Some(error) = &state.error {
                return Err(error.clone());
            }
            room.keep(&mut state);
            window.keep(&mut state);
            state.last_op += 1;
            let op = state.last_op;
            frame.stamp_op(op);
            let pending = PendingOp {
                field,
                owner: owner.clone(),
                bytes,
                handler,
                done,
            };
            state.pending.insert(op, pending);
            self.core.push(&mut state, Control::Frame(frame));
            op
        };
        let core = self.core.clone();
        let reply = async move { receiver.await.unwrap_or_else(|_| Err(core.error())) };
        Ok((op, reply, stream))
    }

    fn name_longest(message: &mut S::Out, upload: &Option<Upload<S::Out>>) -> Result<(), Error> {
        match upload {
            Some(upload) if !(upload.name)(message, u64::MAX) => {
                Err(Error::Misuse("a message without a place for its stream"))
            }
            _ => Ok(()),
        }
    }

    async fn name_stream(
        &self,
        message: &mut S::Out,
        upload: Option<Upload<S::Out>>,
        window: &mut Reservation<'_>,
    ) -> Result<Option<SendStream>, Error> {
        let Some(Upload { length, name }) = upload else {
            return Ok(None);
        };
        let mut slot = Reservation::new(&self.core, "", 0);
        slot.take(Which::Streams).await?;
        let stream = {
            let mut state = self.core.lock();
            if let Some(error) = state.error.clone() {
                drop(state);
                return Err(error);
            }
            slot.keep(&mut state);
            self.announce(&mut state, message.owner(), length)
        };
        let longest = message.encoded_len();
        name(message, stream.handle());
        window.shrink((longest - message.encoded_len()) as i64);
        Ok(Some(stream))
    }

    pub async fn send(&self, message: S::Out) -> Result<(), Error> {
        self.send_with(message, None).await.map(drop)
    }

    pub async fn send_with(
        &self,
        mut message: S::Out,
        upload: Option<Upload<S::Out>>,
    ) -> Result<Option<SendStream>, Error> {
        Self::name_longest(&mut message, &upload)?;
        let bytes = Self::charge(&message, Class::Event)?;
        let cell = message.owner().cell;
        let mut room = Reservation::new(&self.core, &cell, bytes);
        if message.abort_target().is_none() {
            room.take(Which::LaneWindow).await?;
            room.take(Which::Window).await?;
        }
        let stream = self.name_stream(&mut message, upload, &mut room).await?;
        let (frame, _) = Self::encode(&message, Class::Event)?;
        self.enqueue(room, frame, |_| {})?;
        Ok(stream)
    }

    fn enqueue(
        &self,
        room: Reservation<'_>,
        frame: Frame,
        queued: impl FnOnce(&mut State),
    ) -> Result<(), Error> {
        let mut state = self.core.lock();
        if let Some(error) = state.error.clone() {
            drop(state);
            return Err(error);
        }
        room.keep(&mut state);
        queued(&mut state);
        self.core.push(&mut state, Control::Frame(frame));
        Ok(())
    }

    async fn reply(
        &self,
        op: u64,
        mut message: S::Out,
        upload: Option<Upload<S::Out>>,
    ) -> Result<Option<SendStream>, Error> {
        let Some((owner, field)) = self.inbound(op) else {
            return Err(self.core.error());
        };
        let cell = owner.cell.clone();
        message.set_owner(owner);
        Self::name_longest(&mut message, &upload)?;
        let bytes = Self::charge(&message, Class::Reply)?;
        let mut room = Reservation::new(&self.core, &cell, bytes);
        room.take(Which::LaneWindow).await?;
        room.take(Which::Window).await?;
        let stream = self.name_stream(&mut message, upload, &mut room).await?;
        let (frame, got) = Self::encode(&message, Class::Reply)?;
        if got != field {
            return Err(Error::Misuse(
                "the reply does not answer this kind of request",
            ));
        }
        self.enqueue_reply(op, &cell, room, frame)?;
        Ok(stream)
    }

    fn inbound(&self, op: u64) -> Option<(Owner, u32)> {
        let state = self.core.lock();
        let inbound = state.in_ops.get(&op)?;
        Some((inbound.owner.clone(), inbound.field))
    }

    fn enqueue_reply(
        &self,
        op: u64,
        cell: &str,
        room: Reservation<'_>,
        mut frame: Frame,
    ) -> Result<(), Error> {
        frame.stamp_op(op);
        self.enqueue(room, frame, |state| {
            if let Some(inbound) = state.in_ops.remove(&op) {
                state.in_op_bytes -= inbound.bytes;
                if let Some(lane) = state.lanes_in.get_mut(cell) {
                    lane.ops -= 1;
                    lane.op_bytes -= inbound.bytes;
                }
                state.drop_lane_in(cell);
            }
        })
    }

    async fn reply_dropped(&self, op: u64) {
        let Some((owner, field)) = self.inbound(op) else {
            return;
        };
        let cell = owner.cell.clone();
        let mut empty = S::Out::default();
        empty.set_owner(owner);
        let error = bounded_error(
            v1::ErrorKind::Internal,
            "the request was dropped unanswered",
        );
        let mut head = Frame::start(empty.encoded_len() + 128, true);
        empty.encode_raw(&mut head);
        let len = error.encoded_len();
        encode_key(field, WireType::LengthDelimited, &mut head);
        encode_varint((1 + encoded_len_varint(len as u64) + len) as u64, &mut head);
        encode_key(1, WireType::LengthDelimited, &mut head);
        encode_varint(len as u64, &mut head);
        error.encode_raw(&mut head);
        let body = Bytes::new();
        let frame = Frame { head, body };
        let bytes = frame.payload() as i64 + MESSAGE_OVERHEAD;
        let mut room = Reservation::new(&self.core, &cell, bytes);
        if room.take(Which::LaneWindow).await.is_ok() && room.take(Which::Window).await.is_ok() {
            let _ = self.enqueue_reply(op, &cell, room, frame);
        }
    }

    fn decode(&self, payload: Bytes) -> Result<S::In, Error> {
        S::In::decode(payload).map_err(|_| {
            let error = Error::Protocol("message did not decode".to_string());
            self.fail(error.clone());
            error
        })
    }

    async fn read<R: AsyncRead + Unpin>(self, reader: R, first: u64) {
        let mut reader = BufReader::with_capacity(64 << 10, reader);
        let mut failed = self.core.failed.subscribe();
        for seq in first.. {
            let Some(frame) = until_failed(&mut failed, read_payload(&mut reader)).await else {
                return;
            };
            if let Err(error) = frame.and_then(|payload| self.receive(payload, seq)) {
                self.fail(error);
                return;
            }
        }
    }

    fn receive(&self, payload: Bytes, seq: u64) -> Result<(), Error> {
        if let Some(trace) = TRACER.get() {
            trace(false, &payload);
        }
        let field = field_of(&payload)?;
        let class = class_of(field, S::In::TO_ENGINE);
        let Some(class) = class else {
            return violation("unknown message kind");
        };
        let charge = payload.len() as i64 + MESSAGE_OVERHEAD;
        let broken = |_| Error::Protocol("message did not decode".to_string());
        let head = Head::decode(payload.as_ref()).map_err(broken)?;
        if head.seq != seq {
            return violation("sequence gap");
        }
        let op = head.op;
        let owner = Owner {
            cell: head.cell,
            epoch: head.epoch,
            req_id: head.req_id,
        };
        let mut exempt = None;
        if matches!(field, FIELD_ABORT | FIELD_CANCEL_EGRESS) {
            let message = S::In::decode(payload.as_ref()).map_err(broken)?;
            exempt = message.abort_target();
            let whole = message.encoded_len() == payload.len();
            if whole && exempt == Some((None, v1::AbortReason::ShuttingDown as i32)) {
                if let Some(listener) = STOP_LISTENER.get() {
                    listener(&owner);
                }
            }
        }
        if class == Class::Flow {
            return match S::In::decode(payload.clone()).map_err(broken)?.flow() {
                Some(Flow::Stream(frame)) => self.receive_stream(owner, frame, payload.len()),
                Some(Flow::Credit(credit)) => self.receive_lane_credit(credit),
                None => violation("empty envelope"),
            };
        }
        let mut guard = self.core.lock();
        let state = &mut *guard;
        if let Some(error) = &state.error {
            return Err(error.clone());
        }
        let limits = &self.core.limits;
        if (class == Class::Event) != (op == 0) {
            return violation("op does not fit the message kind");
        }
        let mut done = None;
        if class == Class::Reply {
            match state.pending.remove(&op) {
                Some(pending) if pending.field == field && pending.owner == owner => {
                    state.ops.release(pending.bytes);
                    let lane = state.lane_out(&owner.cell, limits);
                    lane.ops.release(pending.bytes);
                    if pending.handler {
                        lane.handlers.release(pending.bytes);
                        state.handlers.release(pending.bytes);
                    }
                    state.drop_lane_out(&owner.cell);
                    done = Some(pending.done);
                }
                _ => return violation("reply answers no request"),
            }
        }
        if let Some((Some(target), reason)) = exempt {
            abort(state, &owner, target, reason);
        }
        let lane = state.lanes_in.entry(owner.cell.clone()).or_default();
        let charge = if exempt.is_some() { 0 } else { charge };
        lane.used += charge;
        state.in_window += charge;
        if lane.used >= limits.lane_window + OVERRUN
            || state.in_window >= limits.conn_window + OVERRUN
        {
            return violation("message beyond the lane window");
        }
        let mut aborted = None;
        if class == Class::Request {
            if op <= state.last_in_op {
                return violation("op is reused");
            }
            if lane.ops >= limits.lane_ops
                || lane.op_bytes + charge >= limits.lane_op_bytes + OVERRUN
                || state.in_ops.len() >= limits.conn_ops
                || state.in_op_bytes + charge >= limits.conn_op_bytes + OVERRUN
            {
                return violation("too many unanswered requests");
            }
            state.last_in_op = op;
            lane.ops += 1;
            lane.op_bytes += charge;
            state.in_op_bytes += charge;
            let (sender, receiver) = watch::channel(None);
            aborted = Some(receiver);
            let inbound = InboundOp {
                field,
                owner: owner.clone(),
                bytes: charge,
                abort: sender,
            };
            state.in_ops.insert(op, inbound);
        }
        let delivery = match done {
            Some(done) => Delivery::Reply {
                payload,
                charge,
                done,
            },
            None => Delivery::Message {
                payload,
                charge,
                op: (op != 0).then_some(op),
                aborted,
            },
        };
        self.deliver(state, owner.cell, delivery);
        Ok(())
    }

    fn receive_lane_credit(&self, credit: v1::LaneCredit) -> Result<(), Error> {
        let mut state = self.core.lock();
        for lane in credit.lanes {
            let bytes = i64::try_from(lane.bytes).unwrap_or(i64::MAX);
            match state.lanes_out.get_mut(&lane.cell) {
                Some(out) if bytes > 0 && bytes <= out.window.bytes => out.window.give_back(bytes),
                _ => return violation("lane credit for more than was sent"),
            }
            state.window.give_back(bytes);
            state.drop_lane_out(&lane.cell);
        }
        Ok(())
    }

    fn deliver(&self, state: &mut State, cell: String, delivery: Delivery) {
        let lane = state.lanes_in.entry(cell.clone()).or_default();
        lane.queue.push_back(delivery);
        if !lane.running {
            lane.running = true;
            state.running += 1;
            self.hooks.runtime.spawn(self.clone().run_lane(cell));
        }
    }

    async fn run_lane(self, cell: String) {
        loop {
            let delivery = {
                let mut state = self.core.lock();
                let Some(lane) = state.lanes_in.get_mut(&cell) else {
                    return;
                };
                let Some(delivery) = lane.queue.pop_front() else {
                    lane.running = false;
                    state.drop_lane_in(&cell);
                    state.running -= 1;
                    if state.running == 0 {
                        self.core.drained.notify_waiters();
                    }
                    return;
                };
                delivery
            };
            let charge = match delivery {
                Delivery::Failed(done, error) => {
                    done(Err(error));
                    0
                }
                Delivery::Reply {
                    payload,
                    charge,
                    done,
                } => {
                    done(Ok(payload));
                    charge
                }
                Delivery::Message {
                    payload,
                    charge,
                    op,
                    aborted,
                } => {
                    if let Ok(message) = self.decode(payload) {
                        let responder = op.zip(aborted).map(|(op, aborted)| Responder {
                            conn: self.clone(),
                            op,
                            answered: false,
                            aborted,
                        });
                        (self.hooks.handle)(Incoming {
                            conn: self.clone(),
                            message,
                            responder,
                        })
                        .await;
                    }
                    charge
                }
            };
            self.owe(&cell, charge);
        }
    }

    fn owe(&self, cell: &str, charge: i64) {
        let mut guard = self.core.lock();
        let state = &mut *guard;
        if charge == 0 || state.error.is_some() {
            return;
        }
        let Some(lane) = state.lanes_in.get_mut(cell) else {
            return;
        };
        if lane.owed == 0 {
            state.returns.push(cell.to_string());
        }
        lane.owed += charge;
        state.return_sum += charge;
        let due = lane.owed >= self.core.limits.lane_window / 2
            || state.returns.len() >= CREDIT_LANES
            || state.return_sum >= self.core.limits.conn_window / 4;
        if due && !state.returning {
            state.returning = true;
            self.core.push(state, Control::LaneCredit);
        }
    }

    async fn write<W: AsyncWrite + Unpin>(self, mut writer: W) {
        let mut failed = self.core.failed.subscribe();
        let mut batch = Vec::new();
        let mut seq = 0;
        loop {
            {
                let mut state = self.core.lock();
                if state.error.is_some() {
                    break;
                }
                state.next_batch(&mut batch);
            }
            if batch.is_empty() {
                self.core.wake.notified().await;
                continue;
            }
            for frame in &mut batch {
                seq += 1;
                frame.stamp(seq);
                if let Some(trace) = TRACER.get() {
                    let payload = [&frame.head[FRAME_HEADER_LEN..], &frame.body[..]].concat();
                    trace(true, &payload);
                }
            }
            let writing = write_all(&mut writer, &batch);
            let Some(written) = until_failed(&mut failed, writing).await else {
                break;
            };
            if let Err(error) = written {
                self.fail(Error::PeerGone(error.to_string()));
                break;
            }
            batch.clear();
        }
        let _ = writer.shutdown().await;
    }

    pub fn open_stream(
        &self,
        owner: Owner,
        length: Option<u64>,
    ) -> Result<SendStream, StreamError> {
        let mut state = self.core.lock();
        if let Some(error) = &state.error {
            return Err(StreamError::Conn(error.clone()));
        }
        if state.streams.n >= self.core.limits.streams {
            let text = "too many open streams";
            return Err(StreamError::ended(StreamCode::Limit, text, false, true));
        }
        state.streams.take(0);
        Ok(self.announce(&mut state, owner, length))
    }

    fn announce(&self, state: &mut State, owner: Owner, length: Option<u64>) -> SendStream {
        state.last_send += 1;
        let handle = S::BIT | state.last_send;
        let sender = Sender {
            opened: false,
            credit: 0,
            out: VecDeque::new(),
            ready: false,
            terminal: false,
            reset: false,
            sent: 0,
            reader_waits_at: Arc::default(),
            error: Arc::default(),
            cancelled: None,
            reader: owner.clone(),
            wake: Arc::new(Notify::new()),
            gone: Arc::new(Notify::new()),
            bound: true,
        };
        let (wake, gone) = (sender.wake.clone(), sender.gone.clone());
        let (error, reader_waits_at) = (sender.error.clone(), sender.reader_waits_at.clone());
        state.senders.insert(handle, sender);
        let frame = Frame::stream(owner, handle, Kind::Open(v1::StreamOpen { length }));
        self.core.push(state, Control::Open(handle, frame));
        SendStream {
            core: self.core.clone(),
            handle,
            length,
            seq: 0,
            sent: 0,
            ended: false,
            error,
            reader_waits_at,
            wake,
            gone,
        }
    }

    pub fn claim(&self, handle: u64, owner: &Owner) -> Option<RecvStream> {
        self.claim_as(handle, owner, |_, _| true)
    }

    fn claim_as(&self, handle: u64, owner: &Owner, now: impl FnOnce(&State, &Limits) -> bool) -> Option<RecvStream> {
        let mut guard = self.core.lock();
        let state = &mut *guard;
        let r = state.receivers.get_mut(&handle)?;
        if r.claimed || r.owner != *owner {
            return None;
        }
        r.claimed = true;
        let stream = RecvStream {
            core: self.core.clone(),
            handle,
            length: r.length,
            wake: r.wake.clone(),
            over: r.over.clone(),
        };
        if now(state, &self.core.limits) {
            state.accept(handle, &self.core.limits);
            self.core.nudge(state);
        }
        Some(stream)
    }

    pub fn claim_waiting(&self, handle: u64, owner: &Owner) -> Option<RecvStream> {
        self.claim_as(handle, owner, |state, limits| state.bound_receivers > limits.streams / 4)
    }

    pub fn accept(&self, handle: u64) {
        let mut guard = self.core.lock();
        let state = &mut *guard;
        state.accept(handle, &self.core.limits);
        self.core.nudge(state);
    }

    pub fn refuse(&self, handle: u64, owner: &Owner, code: StreamCode) -> bool {
        let mut guard = self.core.lock();
        let state = &mut *guard;
        let Some(r) = state.receivers.get_mut(&handle) else {
            return false;
        };
        if r.claimed || r.owner != *owner {
            return false;
        }
        r.claimed = true;
        state.cancel(handle, code, &self.core.limits);
        self.core.nudge(state);
        true
    }

    fn receive_stream(
        &self,
        owner: Owner,
        frame: v1::StreamFrame,
        size: usize,
    ) -> Result<(), Error> {
        let handle = frame.handle;
        let Some(kind) = frame.frame else {
            return violation("stream frame without a kind");
        };
        let from_producer = matches!(
            kind,
            Kind::Open(_) | Kind::Data(_) | Kind::End(_) | Kind::Reset(_)
        );
        if (handle & STREAM_HANDLE_ENGINE_BIT == self.core.bit) == from_producer {
            return violation("stream frame from the wrong side");
        }
        let limits = &self.core.limits;
        let mut guard = self.core.lock();
        let state = &mut *guard;
        if let Some(error) = &state.error {
            return Err(error.clone());
        }
        if let Kind::Open(open) = &kind {
            let number = handle & !STREAM_HANDLE_ENGINE_BIT;
            if number <= state.last_recv || state.bound_receivers >= limits.streams {
                return violation("stream handle reused, or too many streams");
            }
            state.last_recv = number;
            state
                .receivers
                .insert(handle, Receiver::new(owner, open.length));
            state.bound_receivers += 1;
            return Ok(());
        }
        if from_producer {
            let r = match state.receivers.get_mut(&handle) {
                Some(r) if !r.terminal => r,
                _ => return violation("frame for a stream that is not open"),
            };
            match kind {
                Kind::Data(data) => {
                    let Some(v1::stream_data::Payload::Inline(bytes)) = data.payload else {
                        return violation("stream data without inline bytes");
                    };
                    let charge = bytes.len() as i64 + CHUNK_OVERHEAD;
                    if bytes.is_empty()
                        || bytes.len() > MAX_CHUNK
                        || size - bytes.len() > CHUNK_OVERHEAD as usize
                        || charge > r.credit
                        || data.seq != r.seq
                    {
                        return violation(
                            "stream data of a bad size or number, or beyond its window",
                        );
                    }
                    r.credit -= charge;
                    r.seq += 1;
                    r.received += bytes.len() as u64;
                    if r.cancelled {
                        return Ok(());
                    }
                    if r.length.is_some_and(|length| r.received > length) {
                        r.end = Some(mismatch("more bytes than declared", true, false));
                        state.cancel(handle, StreamCode::LengthMismatch, limits);
                        self.core.wake.notify_one();
                        return Ok(());
                    }
                    r.buffer.push_back((bytes, data.ticket));
                    r.buffered += charge;
                    state.buffered += charge;
                }
                Kind::Reset(reset) => {
                    r.terminal = true;
                    if std::mem::take(&mut r.bound) {
                        state.bound_receivers -= 1;
                    }
                    if !r.cancelled {
                        let error = StreamError::ended(reset.code(), &reset.message, true, false);
                        r.end = Some(error);
                    }
                }
                Kind::End(end) => {
                    r.terminal = true;
                    if std::mem::take(&mut r.bound) {
                        state.bound_receivers -= 1;
                    }
                    if r.cancelled {
                    } else if r.length.is_some_and(|length| r.received != length) {
                        r.end = Some(mismatch("fewer bytes than declared", true, false));
                    } else if end.ticket.is_some() {
                        r.buffer.push_back((Bytes::new(), end.ticket));
                        r.buffered += CHUNK_OVERHEAD;
                        state.buffered += CHUNK_OVERHEAD;
                    }
                }
                _ => return violation("stream frame from the wrong side"),
            }
            r.wake.notify_one();
            if r.cancelled {
                state.finish(handle, limits);
                self.core.wake.notify_one();
            }
            return Ok(());
        }
        let Some(s) = state.senders.get_mut(&handle) else {
            return violation("frame for a stream that is not open");
        };
        match kind {
            Kind::Credit(credit) => {
                let bytes = i64::from(credit.bytes);
                if bytes == 0 && credit.reader_waits_at.is_none() || s.credit + bytes > MAX_CREDIT {
                    return violation("bad stream credit");
                }
                if let Some(at) = credit.reader_waits_at {
                    if at > s.sent {
                        return violation("a reader waits after more than was sent");
                    }
                    s.reader_waits_at.store(at, Ordering::Relaxed);
                    s.wake.notify_one();
                }
                if bytes > 0 {
                    s.credit += bytes;
                    s.unbind(&mut state.streams);
                    s.wake.notify_one();
                }
            }
            Kind::Transfer(to) => {
                s.reader = Owner {
                    cell: to.cell,
                    epoch: to.epoch,
                    req_id: to.req_id,
                };
            }
            Kind::Cancel(cancel) => {
                s.cancelled.get_or_insert(cancel.code());
                s.gone.notify_one();
                let error = StreamError::ended(cancel.code(), &cancel.message, true, s.sent == 0);
                let _ = s.error.set(error.clone());
                state.reset(handle, StreamCode::Cancelled, "", error);
                self.core.wake.notify_one();
            }
            _ => {
                if !s.terminal {
                    return violation("stream done before it ended");
                }
                s.gone.notify_one();
                s.unbind(&mut state.streams);
                state.senders.remove(&handle);
            }
        }
        Ok(())
    }
}

fn mismatch(text: &str, remote: bool, before_body: bool) -> StreamError {
    StreamError::ended(StreamCode::LengthMismatch, text, remote, before_body)
}

fn abort(state: &State, owner: &Owner, target: v1::abort::Target, reason: i32) {
    let reason = v1::AbortReason::try_from(reason).unwrap_or(v1::AbortReason::Unspecified);
    if reason == v1::AbortReason::Disconnected {
        return;
    }
    match target {
        v1::abort::Target::TargetOp(op) => {
            if let Some(inbound) = state.in_ops.get(&op) {
                inbound.abort.send_replace(Some(reason));
            }
        }
        v1::abort::Target::TargetReqId(id) => {
            for inbound in state.in_ops.values() {
                if inbound.owner.req_id == id && inbound.owner.cell == owner.cell {
                    inbound.abort.send_replace(Some(reason));
                }
            }
        }
    }
}

impl Receiver {
    fn new(owner: Owner, length: Option<u64>) -> Self {
        Self {
            owner,
            length,
            claimed: false,
            accepted: false,
            window: 0,
            credit: 0,
            seq: 0,
            received: 0,
            buffer: VecDeque::new(),
            buffered: 0,
            held: 0,
            owed: 0,
            granting: false,
            waits: false,
            waits_told: None,
            moving: false,
            cancelled: false,
            terminal: false,
            end: None,
            over: Arc::default(),
            finished: false,
            wake: Arc::new(Notify::new()),
            bound: true,
        }
    }
}

pub struct SendStream {
    core: Arc<Core>,
    handle: u64,
    length: Option<u64>,
    seq: u64,
    sent: u64,
    ended: bool,
    error: Arc<OnceLock<StreamError>>,
    reader_waits_at: Arc<AtomicU64>,
    wake: Arc<Notify>,
    gone: Arc<Notify>,
}

impl SendStream {
    pub fn handle(&self) -> u64 {
        self.handle
    }

    pub async fn gone(&self) {
        loop {
            match self.core.lock().senders.get(&self.handle) {
                Some(s) if s.cancelled.is_none() && !s.reset => {}
                _ => return,
            }
            self.gone.notified().await;
        }
    }

    pub fn reader(&self) -> Option<Owner> {
        let state = self.core.lock();
        state.senders.get(&self.handle).map(|s| s.reader.clone())
    }

    pub async fn write(&mut self, data: Bytes) -> Result<(), StreamError> {
        self.write_held(data, None).await
    }

    pub async fn write_held(
        &mut self,
        mut data: Bytes,
        mut ticket: Option<v1::Ticket>,
    ) -> Result<(), StreamError> {
        let floor = self.core.limits.stream_floor;
        while !data.is_empty() {
            let need = (data.len() as i64 + CHUNK_OVERHEAD).min(floor / 2);
            let credit = loop {
                let credit = self.window(&self.core.lock())?;
                if credit >= need {
                    break credit;
                }
                self.wake.notified().await;
            };
            let size = data
                .len()
                .min(MAX_CHUNK)
                .min((credit - CHUNK_OVERHEAD) as usize);
            let charge = size as i64 + CHUNK_OVERHEAD;
            let core = self.core.clone();
            let mut room = Reservation::new(&core, "", charge);
            room.take(Which::Unsent).await.map_err(StreamError::Conn)?;
            let frame = Frame::data(self.handle, self.seq, data.split_to(size), ticket.as_ref());
            let mut guard = core.lock();
            let state = &mut *guard;
            let Some(s) = state.senders.get_mut(&self.handle) else {
                let gone = self.window(state).err();
                drop(guard);
                return Err(gone.unwrap_or(StreamError::Conn(Error::Closed)));
            };
            let mut error = s.error.get().cloned();
            let total = s.sent + size as u64;
            if error.is_none() && self.length.is_some_and(|length| total > length) {
                let long = mismatch("more bytes than declared", false, s.sent == 0);
                state.reset(self.handle, StreamCode::LengthMismatch, "", long.clone());
                core.wake.notify_one();
                error = Some(long);
            }
            if let Some(error) = error {
                drop(guard);
                return Err(error);
            }
            if let Some(s) = state.senders.get_mut(&self.handle) {
                s.credit -= charge;
                s.sent = total;
                s.out.push_back(Unsent::Chunk(frame));
            }
            room.keep(state);
            state.schedule(self.handle);
            core.wake.notify_one();
            drop(guard);
            self.seq += 1;
            self.sent = total;
            ticket = None;
        }
        Ok(())
    }

    fn window(&self, state: &State) -> Result<i64, StreamError> {
        if let Some(error) = self.error.get() {
            return Err(error.clone());
        }
        match state.senders.get(&self.handle) {
            Some(s) => Ok(s.credit),
            None => Err(StreamError::Conn(Error::Closed)),
        }
    }

    pub async fn written(&mut self) -> Result<(), StreamError> {
        loop {
            {
                let state = self.core.lock();
                if self.reader_waits_at.load(Ordering::Relaxed) >= self.sent {
                    return Ok(());
                }
                self.window(&state)?;
            }
            self.wake.notified().await;
        }
    }

    pub fn error(&self) -> Option<StreamError> {
        self.error.get().cloned()
    }

    pub fn end(self) -> Result<(), StreamError> {
        self.end_held(None)
    }

    pub async fn finish(mut self) -> Result<(), StreamError> {
        self.end_with(None)?;
        loop {
            let open = self.core.lock().senders.contains_key(&self.handle);
            if let Some(error) = self.error.get() {
                return Err(error.clone());
            }
            if !open {
                return Ok(());
            }
            self.gone.notified().await;
        }
    }

    pub fn end_held(mut self, ticket: Option<v1::Ticket>) -> Result<(), StreamError> {
        self.end_with(ticket)
    }

    fn end_with(&mut self, ticket: Option<v1::Ticket>) -> Result<(), StreamError> {
        let mut state = self.core.lock();
        self.window(&state)?;
        let Some(s) = state.senders.get_mut(&self.handle) else {
            return Ok(());
        };
        if self.length.is_some_and(|length| s.sent != length) {
            let short = mismatch("fewer bytes than declared", false, s.sent == 0);
            state.reset(self.handle, StreamCode::LengthMismatch, "", short.clone());
            self.core.wake.notify_one();
            return Err(short);
        }
        let end = Kind::End(v1::StreamEnd { ticket });
        let frame = Frame::stream(Owner::default(), self.handle, end);
        s.out.push_back(Unsent::End(frame));
        state.schedule(self.handle);
        self.core.wake.notify_one();
        drop(state);
        self.ended = true;
        Ok(())
    }

    pub fn reset(mut self, code: StreamCode, text: &str) {
        self.reset_with(code, text);
        self.ended = true;
    }

    fn reset_with(&self, code: StreamCode, text: &str) {
        let mut state = self.core.lock();
        let error = StreamError::ended(code, text, false, false);
        state.reset(self.handle, code, text, error);
        self.core.wake.notify_one();
    }
}

impl Drop for SendStream {
    fn drop(&mut self) {
        if !self.ended {
            self.reset_with(StreamCode::Closed, "the producer went away");
        }
    }
}

pub struct Chunk {
    pub data: Bytes,
    pub ticket: Option<v1::Ticket>,
    core: Arc<Core>,
    handle: u64,
    charge: i64,
}

impl Drop for Chunk {
    fn drop(&mut self) {
        self.data = Bytes::new();
        let mut state = self.core.lock();
        if state.error.is_none() {
            state.release(self.handle, self.charge, &self.core.limits);
            self.core.nudge(&state);
        }
    }
}

pub struct RecvStream {
    core: Arc<Core>,
    handle: u64,
    length: Option<u64>,
    wake: Arc<Notify>,
    over: Arc<OnceLock<Option<StreamError>>>,
}

impl RecvStream {
    pub fn handle(&self) -> u64 {
        self.handle
    }

    pub fn length(&self) -> Option<u64> {
        self.length
    }

    pub async fn next(&mut self) -> Result<Option<Chunk>, StreamError> {
        loop {
            {
                let mut guard = self.core.lock();
                if let Some(over) = self.over.get() {
                    return over.clone().map_or(Ok(None), Err);
                }
                let state = &mut *guard;
                state.accept(self.handle, &self.core.limits);
                self.core.nudge(state);
                let Some(r) = state.receivers.get_mut(&self.handle) else {
                    let error = state.error.clone().unwrap_or(Error::Closed);
                    return Err(StreamError::Conn(error));
                };
                if let Some((data, ticket)) = r.buffer.pop_front() {
                    let charge = data.len() as i64 + CHUNK_OVERHEAD;
                    r.buffered -= charge;
                    r.held += charge;
                    return Ok(Some(Chunk {
                        data,
                        ticket,
                        core: self.core.clone(),
                        handle: self.handle,
                        charge,
                    }));
                }
                if r.terminal || r.cancelled {
                    let end = r.end.clone();
                    state.finish(self.handle, &self.core.limits);
                    self.core.nudge(state);
                    return end.map_or(Ok(None), Err);
                }
                if r.waits_told != Some(r.received) && !r.waits {
                    r.waits = true;
                    state.grant(self.handle);
                    self.core.nudge(state);
                }
            }
            self.wake.notified().await;
        }
    }

    pub fn cancel(self, code: StreamCode) {
        self.cancel_with(code);
    }

    fn cancel_with(&self, code: StreamCode) {
        let mut state = self.core.lock();
        state.cancel(self.handle, code, &self.core.limits);
        self.core.wake.notify_one();
    }

    pub fn set_owner(&mut self, owner: Option<Owner>) {
        let mut state = self.core.lock();
        if let Some(r) = state.receivers.get_mut(&self.handle) {
            r.owner = owner.unwrap_or_default();
            if !r.moving && !r.terminal && !r.cancelled {
                r.moving = true;
                self.core.push(&mut state, Control::Transfer(self.handle));
            }
        }
    }
}

impl Drop for RecvStream {
    fn drop(&mut self) {
        self.cancel_with(StreamCode::Closed);
    }
}

async fn until_failed<T>(
    failed: &mut watch::Receiver<bool>,
    work: impl Future<Output = T>,
) -> Option<T> {
    let mut failed = pin!(failed.wait_for(|failed| *failed));
    let mut work = pin!(work);
    std::future::poll_fn(|context| {
        if failed.as_mut().poll(context).is_ready() {
            return Poll::Ready(None);
        }
        work.as_mut().poll(context).map(Some)
    })
    .await
}

async fn read_payload<R: AsyncRead + Unpin>(reader: &mut R) -> Result<Bytes, Error> {
    let gone = |error: std::io::Error| Error::PeerGone(error.to_string());
    let len = reader.read_u32().await.map_err(gone)? as usize;
    if len > MAX_FRAME_LEN {
        return violation("oversized frame");
    }
    let mut payload = BytesMut::with_capacity(len);
    let mut limited = reader.take(len as u64);
    while payload.len() < len {
        if limited.read_buf(&mut payload).await.map_err(gone)? == 0 {
            return Err(Error::PeerGone("ended inside a frame".to_string()));
        }
    }
    Ok(payload.freeze())
}

async fn write_all<W: AsyncWrite + Unpin>(writer: &mut W, batch: &[Frame]) -> std::io::Result<()> {
    let mut parts: Vec<&[u8]> = Vec::with_capacity(batch.len() * 2);
    for frame in batch {
        parts.push(&frame.head);
        if !frame.body.is_empty() {
            parts.push(&frame.body);
        }
    }
    let mut first = 0;
    while first < parts.len() {
        let mut slices = [IoSlice::new(&[]); 64];
        let count = (parts.len() - first).min(slices.len());
        for (slice, part) in slices.iter_mut().zip(&parts[first..]) {
            *slice = IoSlice::new(part);
        }
        let mut written = writer.write_vectored(&slices[..count]).await?;
        if written == 0 {
            return Err(std::io::ErrorKind::WriteZero.into());
        }
        while written > 0 {
            let part = parts[first];
            if written < part.len() {
                parts[first] = &part[written..];
                break;
            }
            written -= part.len();
            first += 1;
        }
    }
    writer.flush().await
}

