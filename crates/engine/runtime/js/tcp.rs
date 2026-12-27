// Lines that end in "SHIELD" are new or changed by Reactive Technologies LLC,
// Copyright 2026. What is new in them is under the PolyForm Shield License 1.0.0
// only: see LICENSE at the top of the repository. The other lines stay under the
// licenses that NOTICE and THIRD-PARTY-NOTICES.txt name.

use std::cell::Cell; // SHIELD
use std::collections::BTreeMap;
use std::future::Future;

use bytes::Bytes;
use futures_util::future::FutureExt; // SHIELD
use futures_util::future::Shared; // SHIELD
use tokio::sync::Notify;
use tokio::sync::mpsc;
use tokio::sync::oneshot;
use tokio::sync::watch; // SHIELD

use super::*;
use crate::host_channels::Held; // SHIELD
use crate::host_channels::TcpConnectReq; // SHIELD
use crate::host_channels::TcpEnd; // SHIELD
use crate::host_channels::TcpEntry; // SHIELD
use crate::host_channels::TcpOwner; // SHIELD
use crate::host_channels::TcpSide; // SHIELD
use crate::host_channels::TcpSocket; // SHIELD
use crate::host_channels::TCP_TX; // SHIELD

const GLOBAL_SCOPE: &str = "Disallowed operation called within global scope. Asynchronous I/O \
     (ex: fetch() or connect()), setting a timeout, and generating random values are not allowed \
     within global scope. To fix this error, perform this operation within a handler. \
     https://developers.cloudflare.com/workers/runtime-apis/handlers/"; // SHIELD for lines 28-31
const CUT_SHORT: &str = "the code that wrote to it last may not use it any more."; // SHIELD
const EVENT_ENDED: &str = "the event that was using it ended."; // SHIELD

const NOT_BYTES: &str = "This TransformStream is being used as a byte stream, but received an \
                         object of non-ArrayBuffer/ArrayBufferView type on its writable side."; // SHIELD for lines 35-36

const NO_EVENT: &str = // SHIELD
    "This code cannot use a socket: the request or event that it belongs to is over, or it has none."; // SHIELD

const MOST_WAITING: usize = 16 << 20; // SHIELD

const MOST_OF_ALL: usize = 128 << 20; // SHIELD

const COST_OF_ONE: usize = 4 << 10; // SHIELD

thread_local! {
    static TOP_LEVEL: Cell<bool> = const { Cell::new(false) }; // SHIELD
} // SHIELD

pub(super) fn at_top_level<T>(work: impl FnOnce() -> T) -> T { // SHIELD
    let before = TOP_LEVEL.replace(true); // SHIELD
    let done = work(); // SHIELD
    TOP_LEVEL.set(before); // SHIELD
    done // SHIELD
} // SHIELD

pub(super) fn refused_at_top_level() -> Option<&'static str> { // SHIELD
    TOP_LEVEL.get().then_some(GLOBAL_SCOPE) // SHIELD
}

#[derive(Default)]
pub(super) struct Sockets(Mutex<Table>); // SHIELD

#[derive(Default)]
struct Table { // SHIELD
    last: u32, // SHIELD
    open: HashMap<u32, Socket>, // SHIELD
    waiting: HashMap<Owner, Weak<Waiting>>, // SHIELD
    all: Arc<Waiting>, // SHIELD
    last_question: u32, // SHIELD
    questions: HashMap<u32, Question>, // SHIELD
} // SHIELD

struct Question { // SHIELD
    context: Arc<IoContext>,
    held: oneshot::Sender<Held>, // SHIELD
} // SHIELD

struct Socket { // SHIELD
    owner: Owner, // SHIELD
    connection: TcpOwner, // SHIELD
    reads: Option<Reads>, // SHIELD
    ended: watch::Receiver<TcpEnd>, // SHIELD
    waiting: Arc<Waiting>, // SHIELD
    let_go: LetGo, // SHIELD
    last_writer: Option<Writer>, // SHIELD
    last_answer: Option<Answered>, // SHIELD
} // SHIELD

struct Writer { // SHIELD
    event: u64, // SHIELD
    driver: Option<Arc<Notify>>, // SHIELD
} // SHIELD

impl Writer { // SHIELD
    fn new(state: &ActorRuntimeState, event: u64) -> Self { // SHIELD
        let context = state.io_contexts.lock().unwrap().get(&event).cloned(); // SHIELD
        let context = context.and_then(|context| context.upgrade()); // SHIELD
        let driver = context.map(|context| context.handed_wake.clone()); // SHIELD
        Self { event, driver } // SHIELD
    } // SHIELD
} // SHIELD

impl Drop for Writer { // SHIELD
    fn drop(&mut self) {
        if let Some(driver) = &self.driver { // SHIELD
            driver.notify_one(); // SHIELD
        } // SHIELD
    } // SHIELD
} // SHIELD

type Answered = Shared<oneshot::Receiver<()>>; // SHIELD

impl Socket { // SHIELD
    fn put(&mut self, entry: TcpEntry, answered: oneshot::Receiver<()>) { // SHIELD
        self.connection.put(entry); // SHIELD
        self.last_answer = Some(answered.shared()); // SHIELD
    } // SHIELD

    fn last_event(&self) -> Option<u64> { // SHIELD
        self.last_writer.as_ref().map(|writer| writer.event) // SHIELD
    } // SHIELD
} // SHIELD

struct Used { // SHIELD
    number: u32, // SHIELD
    owner: Owner, // SHIELD
    let_go: LetGo, // SHIELD
    last_answer: Option<Answered>, // SHIELD
}

#[derive(Clone, Default)]
struct LetGo(Arc<OnceLock<String>>); // SHIELD

impl LetGo { // SHIELD
    fn text(&self) -> String { // SHIELD
        let why = self.0.get().map_or(EVENT_ENDED, String::as_str); // SHIELD
        format!("The socket was closed: {why}") // SHIELD
    } // SHIELD
} // SHIELD

struct Awaited { // SHIELD
    let_go: LetGo, // SHIELD
    state: Weak<ActorRuntimeState>, // SHIELD
    waits: Arc<AtomicBool>, // SHIELD
} // SHIELD

impl Drop for Awaited { // SHIELD
    fn drop(&mut self) {
        let waits = self.waits.load(Ordering::Acquire); // SHIELD
        if let Some(state) = waits.then(|| self.state.upgrade()).flatten() { // SHIELD
            let lost = |socket: &Socket| Arc::ptr_eq(&socket.let_go.0, &self.let_go.0); // SHIELD
            for socket in state.tcp.take(lost) { // SHIELD
                socket.connection.cut(); // SHIELD
            }
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Hash)] // SHIELD
enum Owner { // SHIELD
    Object(u64), // SHIELD
    Request(u64), // SHIELD
} // SHIELD

struct Reads { // SHIELD
    pieces: Arc<tokio::sync::Mutex<mpsc::Receiver<Bytes>>>, // SHIELD
    held: watch::Sender<()>, // SHIELD
} // SHIELD

impl Reads { // SHIELD
    fn new(pieces: mpsc::Receiver<Bytes>) -> Self { // SHIELD
        Self { // SHIELD
            pieces: Arc::new(tokio::sync::Mutex::new(pieces)), // SHIELD
            held: watch::Sender::new(()), // SHIELD
        }
    }
}

#[derive(Default)]
struct Waiting { // SHIELD
    chunks: Mutex<Chunks>, // SHIELD
    all: Option<Arc<Waiting>>, // SHIELD
}

#[derive(Default)]
struct Chunks { // SHIELD
    sum: usize, // SHIELD
    sizes: BTreeMap<usize, usize>, // SHIELD
} // SHIELD

impl Waiting { // SHIELD
    fn take(self: &Arc<Self>, bytes: usize) -> Result<Place, String> { // SHIELD
        let of_all = self.all.as_ref().map(|all| all.take(bytes)).transpose()?; // SHIELD
        let most = of_all.as_ref().map_or(MOST_OF_ALL, |_| MOST_WAITING); // SHIELD
        let size = bytes + COST_OF_ONE; // SHIELD
        let mut chunks = self.chunks.lock().unwrap(); // SHIELD
        let largest = chunks // SHIELD
            .sizes // SHIELD
            .keys() // SHIELD
            .next_back()
            .map_or(size, |&l| l.max(size)); // SHIELD
        if chunks.sum + size - largest > most { // SHIELD
            return Err(format!("write failed: more than {} MiB wait to be sent", most >> 20)); // SHIELD
        } // SHIELD
        chunks.sum += size; // SHIELD
        *chunks.sizes.entry(size).or_default() += 1; // SHIELD
        Ok(Place { // SHIELD
            waiting: self.clone(), // SHIELD
            size, // SHIELD
            _of_all: of_all.map(Box::new), // SHIELD
        }) // SHIELD
    } // SHIELD
} // SHIELD

struct Place { // SHIELD
    waiting: Arc<Waiting>, // SHIELD
    size: usize, // SHIELD
    _of_all: Option<Box<Place>>, // SHIELD
} // SHIELD

struct Chunk { // SHIELD
    bytes: Vec<u8>,
    _place: Place, // SHIELD
} // SHIELD

impl AsRef<[u8]> for Chunk { // SHIELD
    fn as_ref(&self) -> &[u8] { // SHIELD
        &self.bytes // SHIELD
    } // SHIELD
} // SHIELD

impl Drop for Place { // SHIELD
    fn drop(&mut self) {
        let mut chunks = self.waiting.chunks.lock().unwrap(); // SHIELD
        chunks.sum -= self.size; // SHIELD
        let std::collections::btree_map::Entry::Occupied(mut many) = chunks.sizes.entry(self.size) // SHIELD
        else { // SHIELD
            unreachable!("a chunk is counted while it has a place"); // SHIELD
        }; // SHIELD
        *many.get_mut() -= 1; // SHIELD
        if *many.get() == 0 { // SHIELD
            many.remove(); // SHIELD
        } // SHIELD
    } // SHIELD
} // SHIELD

fn runs(cell: &str) -> bool { // SHIELD
    RuntimeClass::of(cell).is_some_and(RuntimeClass::runs) // SHIELD
} // SHIELD

impl Owner { // SHIELD
    fn of(context: &IoContext) -> Self { // SHIELD
        match &context.instance { // SHIELD
            Some(instance) if !runs(&instance.scope) => Self::Object(instance.id()), // SHIELD
            _ => Self::Request(context.id), // SHIELD
        } // SHIELD
    } // SHIELD

    fn refuses(self) -> String { // SHIELD
        let why = match self { // SHIELD
            Self::Object(_) => websocket::ANOTHER_OBJECT, // SHIELD
            Self::Request(_) => websocket::ANOTHER_REQUEST, // SHIELD
        }; // SHIELD
        why.replace("WebSocket", "Socket") // SHIELD
    } // SHIELD
} // SHIELD

impl Table { // SHIELD
    fn add(&mut self, socket: Socket) -> u32 { // SHIELD
        self.last += 1; // SHIELD
        self.open.insert(self.last, socket); // SHIELD
        self.last // SHIELD
    } // SHIELD

    fn waiting(&mut self, owner: Owner) -> Arc<Waiting> { // SHIELD
        self.waiting.retain(|_, count| count.strong_count() > 0); // SHIELD
        if let Some(count) = self.waiting.get(&owner).and_then(Weak::upgrade) { // SHIELD
            return count; // SHIELD
        } // SHIELD
        let count = Arc::new(Waiting { // SHIELD
            all: Some(self.all.clone()), // SHIELD
            ..Default::default()
        });
        self.waiting.insert(owner, Arc::downgrade(&count)); // SHIELD
        count // SHIELD
    } // SHIELD
} // SHIELD

impl Sockets { // SHIELD
    pub(super) fn end_turn(&self) { // SHIELD
        let left = std::mem::take(&mut self.0.lock().unwrap().questions); // SHIELD
        drop(left); // SHIELD
    } // SHIELD

    pub(super) fn end_of_request(&self, id: u64, broke_off: bool) { // SHIELD
        for socket in self.take(|socket| socket.owner == Owner::Request(id)) { // SHIELD
            if broke_off && socket.last_writer.is_some() { // SHIELD
                socket.connection.cut(); // SHIELD
            } // SHIELD
        } // SHIELD
    } // SHIELD

    pub(super) fn wrote_last(&self, event: Option<u64>) -> bool { // SHIELD
        let open = &self.0.lock().unwrap().open; // SHIELD
        let is_last = |socket: &Socket| { // SHIELD
            matches!(socket.owner, Owner::Object(_)) && socket.last_event() == event // SHIELD
        }; // SHIELD
        event.is_some() && open.values().any(is_last) // SHIELD
    } // SHIELD

    fn cut_off(&self, number: u32, why: &str) { // SHIELD
        let socket = self.0.lock().unwrap().open.remove(&number); // SHIELD
        if let Some(socket) = socket { // SHIELD
            let _ = socket.let_go.0.set(why.to_string()); // SHIELD
            socket.connection.abort(); // SHIELD
        } // SHIELD
    } // SHIELD

    pub(super) fn end_of_object(&self, instance: u64, why: &str) { // SHIELD
        for socket in self.take(|socket| socket.owner == Owner::Object(instance)) { // SHIELD
            let _ = socket.let_go.0.set(why.to_string()); // SHIELD
            socket.connection.cut(); // SHIELD
        } // SHIELD
    } // SHIELD

    fn take(&self, is: impl Fn(&Socket) -> bool) -> Vec<Socket> { // SHIELD
        let open = &mut self.0.lock().unwrap().open; // SHIELD
        open.extract_if(|_, socket| is(socket)) // SHIELD
            .map(|(_, socket)| socket) // SHIELD
            .collect() // SHIELD
    } // SHIELD
} // SHIELD

fn refusal(egress: &EgressPolicy, event: Option<&EgressFrame>) -> Option<&'static str> { // SHIELD
    match egress { // SHIELD
        EgressPolicy::Deny => {
            Some("This worker is not permitted to access the internet via global functions.") // SHIELD
        } // SHIELD
        EgressPolicy::Broker(_) => {
            Some("A globalOutbound Fetcher cannot broker connect() in cellobjects.") // SHIELD
        } // SHIELD
        EgressPolicy::Channel => event // SHIELD
            .is_some_and(|event| event.root.is_some()) // SHIELD
            .then_some("the host does not carry the TCP sockets of a Durable Object facet"), // SHIELD
    } // SHIELD
} // SHIELD

fn event_of(scope: &mut v8::PinScope, socket: Option<Owner>) -> Result<Arc<IoContext>, String> { // SHIELD
    if !has_lent_number(scope) { // SHIELD
        let own = current_reaction_io_context(scope); // SHIELD
        if let Some(own) = own.filter(|own| own.accepts_handed_ops()) { // SHIELD
            if own.instance.is_none() && turn_watch::is_ending(&actor_runtime_state(scope), &own) { // SHIELD
                return Err(NO_EVENT.to_string()); // SHIELD
            } // SHIELD
            return match socket.filter(|owner| *owner != Owner::of(&own)) { // SHIELD
                Some(owner) => Err(owner.refuses()), // SHIELD
                None => Ok(own), // SHIELD
            }; // SHIELD
        } // SHIELD
    } // SHIELD
    let running = current_context(); // SHIELD
    if socket == Some(Owner::of(&running)) { // SHIELD
        return Ok(running); // SHIELD
    } // SHIELD
    Err(NO_EVENT.to_string()) // SHIELD
} // SHIELD

fn writer(scope: &mut v8::PinScope) -> Option<u64> { // SHIELD
    (!has_lent_number(scope)) // SHIELD
        .then(|| reaction_continuation_id(scope)) // SHIELD
        .flatten() // SHIELD
} // SHIELD

fn refuse(scope: &mut v8::PinScope, number: u32) -> bool { // SHIELD
    let sockets = &actor_runtime_state(scope).tcp; // SHIELD
    let last = sockets // SHIELD
        .0 // SHIELD
        .lock() // SHIELD
        .unwrap() // SHIELD
        .open // SHIELD
        .get(&number) // SHIELD
        .and_then(Socket::last_event); // SHIELD
    let ends = last.is_some() && last == writer(scope); // SHIELD
    if ends { // SHIELD
        sockets.cut_off(number, CUT_SHORT); // SHIELD
    } // SHIELD
    ends // SHIELD
} // SHIELD

type Answer = Option<Result<asyncrt::OpOut, String>>; // SHIELD

const ITS_OWN: asyncrt::OpLifetime = asyncrt::OpLifetime::IoContext; // SHIELD
const FROM_OUTSIDE: asyncrt::OpLifetime = asyncrt::OpLifetime::Invocation; // SHIELD

fn start<'s>( // SHIELD
    scope: &mut v8::PinScope<'s, '_>,
    kind: asyncrt::OpLifetime, // SHIELD
    socket: Option<&Used>, // SHIELD
    let_go: &LetGo, // SHIELD
    operation: impl Future<Output = Answer> + Send + 'static, // SHIELD
) -> Result<(Arc<IoContext>, v8::Local<'s, v8::Value>), String> { // SHIELD
    let state = actor_runtime_state(scope);
    let waits = Arc::new(AtomicBool::new(true)); // SHIELD
    let awaited = Awaited { // SHIELD
        let_go: let_go.clone(), // SHIELD
        state: Arc::downgrade(&state), // SHIELD
        waits: waits.clone(), // SHIELD
    }; // SHIELD
    let (id, mut operation) = asyncrt::operation(async move { // SHIELD
        let answer = operation.await; // SHIELD
        awaited.waits.store(false, Ordering::Release); // SHIELD
        answer.unwrap_or_else(|| Ok(awaited.let_go.text().into())) // SHIELD
    });
    let promise = promise_for(scope, id);
    let refused = loop { // SHIELD
        let event = match event_of(scope, socket.map(|socket| socket.owner)) { // SHIELD
            Ok(event) => event, // SHIELD
            Err(why) => break why, // SHIELD
        }; // SHIELD
        let lifetime = match Owner::of(&event) { // SHIELD
            Owner::Object(_) => kind, // SHIELD
            Owner::Request(_) => asyncrt::OpLifetime::Handler, // SHIELD
        }; // SHIELD
        if let Some(cell) = event.cell() { // SHIELD
            sections::assign(id, lifetime, Some(&cell)); // SHIELD
            let driver = operation_continuation_id(scope); // SHIELD
            if let Some(driver) = driver.filter(|driver| Some(*driver) != event.continuation_id()) { // SHIELD
                sections::assign_in_block(id, &cell, driver); // SHIELD
            } // SHIELD
        } // SHIELD
        operation = match event.hand_op(id, operation, lifetime) { // SHIELD
            Ok(()) => return Ok((event, promise)), // SHIELD
            Err(operation) => operation, // SHIELD
        }; // SHIELD
        if Arc::ptr_eq(&event, &current_context()) { // SHIELD
            break NO_EVENT.to_string(); // SHIELD
        } // SHIELD
    }; // SHIELD
    waits.store(false, Ordering::Release); // SHIELD
    state.promises.lock().unwrap().remove(&id); // SHIELD
    if let Some(socket) = socket { // SHIELD
        refuse(scope, socket.number); // SHIELD
    } // SHIELD
    Err(refused) // SHIELD
} // SHIELD

fn ask_gate(scope: &mut v8::PinScope, context: &Arc<IoContext>) -> Held { // SHIELD
    if current_cell_event(context).is_none() { // SHIELD
        return Held::open(); // SHIELD
    } // SHIELD
    let (question, held) = Held::later(); // SHIELD
    let state = actor_runtime_state(scope);
    let name = {
        let mut table = state.tcp.0.lock().unwrap(); // SHIELD
        table.last_question = table.last_question.wrapping_add(1); // SHIELD
        let name = table.last_question; // SHIELD
        let context = context.clone(); // SHIELD
        let question = Question { // SHIELD
            context, // SHIELD
            held: question, // SHIELD
        }; // SHIELD
        table.questions.insert(name, question); // SHIELD
        name // SHIELD
    }; // SHIELD
    let name = number(scope, name.into()); // SHIELD
    if let Some(asks) = v8::Function::builder(ask_now).data(name).build(scope) { // SHIELD
        scope.enqueue_microtask(asks); // SHIELD
    } // SHIELD
    held // SHIELD
} // SHIELD

fn ask_now( // SHIELD
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    _rv: v8::ReturnValue<v8::Value>,
) {
    let name = args.data().uint32_value(scope).unwrap_or_default(); // SHIELD
    let state = actor_runtime_state(scope);
    let question = state.tcp.0.lock().unwrap().questions.remove(&name); // SHIELD
    let Some(Question { context, held }) = question else { // SHIELD
        return; // SHIELD
    }; // SHIELD
    if held.is_closed() || turn_watch::refusal(&state, || context.instance.clone()).is_some() { // SHIELD
        return; // SHIELD
    } // SHIELD
    with_egress_gate(&context, cellobjects_engine_logic::Channel::Tcp, move |gate| { // SHIELD
        let _ = held.send(ask_egress_gate(gate)); // SHIELD
    }); // SHIELD
} // SHIELD

fn with_socket<T>( // SHIELD
    scope: &mut v8::PinScope,
    args: &v8::FunctionCallbackArguments,
    work: impl FnOnce(&mut Socket) -> T, // SHIELD
) -> Option<T> { // SHIELD
    let number = args.get(0).uint32_value(scope)?; // SHIELD
    let state = actor_runtime_state(scope);
    let mut table = state.tcp.0.lock().unwrap(); // SHIELD
    table.open.get_mut(&number).map(work) // SHIELD
} // SHIELD

fn used(scope: &mut v8::PinScope, args: &v8::FunctionCallbackArguments) -> Option<Used> { // SHIELD
    let number = args.get(0).uint32_value(scope)?; // SHIELD
    with_socket(scope, args, |socket| Used { // SHIELD
        number, // SHIELD
        owner: socket.owner, // SHIELD
        let_go: socket.let_go.clone(), // SHIELD
        last_answer: socket.last_answer.clone(), // SHIELD
    }) // SHIELD
} // SHIELD

async fn answer_of( // SHIELD
    answer: oneshot::Receiver<Result<(), String>>, // SHIELD
    held: impl Send + 'static, // SHIELD
) -> Answer { // SHIELD
    let answer = answer.await.ok(); // SHIELD
    drop(held); // SHIELD
    answer.map(|answer| answer.map(|()| String::new().into())) // SHIELD
} // SHIELD

fn in_order( // SHIELD
    before: Option<Answered>, // SHIELD
    answer: impl Future<Output = Answer>, // SHIELD
) -> (impl Future<Output = Answer>, oneshot::Receiver<()>) { // SHIELD
    let (heard, answered) = oneshot::channel(); // SHIELD
    let answer = async move { // SHIELD
        let answer = answer.await?; // SHIELD
        if let Some(before) = before { // SHIELD
            let _ = before.await; // SHIELD
        } // SHIELD
        Some(answer.map(|_| asyncrt::OpOut::Heard(heard))) // SHIELD
    }; // SHIELD
    (answer, answered) // SHIELD
} // SHIELD

fn over<'s>(scope: &mut v8::PinScope<'s, '_>, why: &str) -> v8::Local<'s, v8::Value> { // SHIELD
    let resolver = v8::PromiseResolver::new(scope).unwrap();
    let why = text(scope, why); // SHIELD
    resolver.resolve(scope, why); // SHIELD
    resolver.get_promise(scope).into() // SHIELD
} // SHIELD

fn text<'s>(scope: &mut v8::PinScope<'s, '_>, text: &str) -> v8::Local<'s, v8::Value> { // SHIELD
    v8::String::new(scope, text).unwrap().into() // SHIELD
} // SHIELD

fn throw(scope: &mut v8::PinScope, why: &str) { // SHIELD
    let message = v8::String::new(scope, why).unwrap(); // SHIELD
    let exception = v8::Exception::error(scope, message);
    scope.throw_exception(exception);
}

fn number<'s>(scope: &mut v8::PinScope<'s, '_>, number: f64) -> v8::Local<'s, v8::Value> { // SHIELD
    v8::Number::new(scope, number).into() // SHIELD
} // SHIELD

fn array<'s>( // SHIELD
    scope: &mut v8::PinScope<'s, '_>,
    mut rv: v8::ReturnValue<v8::Value>,
    values: &[v8::Local<'s, v8::Value>], // SHIELD
) { // SHIELD
    rv.set(v8::Array::new_with_elements(scope, values).into()); // SHIELD
}

pub(super) fn op_tcp_connect(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    if let Some(refusal) = refused_at_top_level() { // SHIELD
        return rv.set(text(scope, refusal)); // SHIELD
    } // SHIELD
    let state = actor_runtime_state(scope);
    let (side, socket) = TcpSide::new(); // SHIELD
    let TcpSocket { // SHIELD
        opened, // SHIELD
        reads, // SHIELD
        ended, // SHIELD
    } = socket; // SHIELD
    let let_go = LetGo::default(); // SHIELD
    let event = event_of(scope, None); // SHIELD
    if event.is_err() && !turn_watch::tells_again(&state, reaction_continuation_id(scope)) { // SHIELD
        let never = v8::PromiseResolver::new(scope).unwrap().get_promise(scope); // SHIELD
        let values = [number(scope, 0.0), never.into()]; // SHIELD
        return array(scope, rv, &values); // SHIELD
    } // SHIELD
    let started = event.and_then(|event| { // SHIELD
        if let Some(why) = refusal(&state.egress, current_cell_event(&event).as_ref()) { // SHIELD
            return Err(why.to_string()); // SHIELD
        } // SHIELD
        event.charge_subrequest()?; // SHIELD
        start(scope, ITS_OWN, None, &let_go, answer_of(opened, ())) // SHIELD
    }); // SHIELD
    let (event, opened) = match started { // SHIELD
        Ok(started) => started, // SHIELD
        Err(why) => { // SHIELD
            let values = [number(scope, 0.0), rejected_promise(scope, &why)]; // SHIELD
            return array(scope, rv, &values); // SHIELD
        } // SHIELD
    }; // SHIELD
    let (connection, owner) = TcpOwner::new(); // SHIELD
    let request = TcpConnectReq { // SHIELD
        caller: event.host_request(), // SHIELD
        gate: ask_gate(scope, &event), // SHIELD
        host: args.get(0).to_rust_string_lossy(scope), // SHIELD
        port: args.get(1).uint32_value(scope).unwrap_or_default() as u16, // SHIELD
        secure: args.get(2).is_true(), // SHIELD
        owner, // SHIELD
        side, // SHIELD
    }; // SHIELD
    if let Some(host) = TCP_TX.get() { // SHIELD
        let _ = host.send(request); // SHIELD
    } // SHIELD
    let named = { // SHIELD
        let mut table = state.tcp.0.lock().unwrap(); // SHIELD
        let owner = Owner::of(&event); // SHIELD
        let waiting = table.waiting(owner); // SHIELD
        table.add(Socket { // SHIELD
            owner, // SHIELD
            connection, // SHIELD
            reads: Some(Reads::new(reads)), // SHIELD
            ended, // SHIELD
            waiting, // SHIELD
            let_go, // SHIELD
            last_writer: None, // SHIELD
            last_answer: None, // SHIELD
        }) // SHIELD
    }; // SHIELD
    let values = [number(scope, named.into()), opened]; // SHIELD
    array(scope, rv, &values); // SHIELD
}

pub(super) fn op_tcp_read(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let reads = with_socket(scope, &args, |socket| { // SHIELD
        let reads = socket.reads.as_ref()?; // SHIELD
        let held = reads.held.subscribe(); // SHIELD
        let ended = socket.ended.clone(); // SHIELD
        Some((reads.pieces.clone(), held, ended)) // SHIELD
    }); // SHIELD
    let (Some((pieces, mut held, ended)), Some(socket)) = (reads.flatten(), used(scope, &args)) // SHIELD
    else { // SHIELD
        return rv.set(over(scope, &LetGo::default().text())); // SHIELD
    }; // SHIELD
    let read = async move { // SHIELD
        let mut pieces = pieces.lock().await; // SHIELD
        let piece = asyncrt::select_biased! { // SHIELD
            "a read that nobody waits for any more takes no piece"; // SHIELD
            _ = held.changed() => return None, // SHIELD
            piece = pieces.recv() => piece, // SHIELD
        }; // SHIELD
        if let Some(piece) = piece { // SHIELD
            return Some(Ok(Vec::from(piece).into())); // SHIELD
        } // SHIELD
        match &*ended.borrow() { // SHIELD
            TcpEnd::Done => Some(Ok(String::new().into())), // SHIELD
            TcpEnd::Failed(why) => Some(Err(why.clone())), // SHIELD
            TcpEnd::Open => None, // SHIELD
        } // SHIELD
    }; // SHIELD
    let started = start(scope, FROM_OUTSIDE, Some(&socket), &socket.let_go, read); // SHIELD
    rv.set(started.map_or_else(|why| rejected_promise(scope, &why), |(_, read)| read)); // SHIELD
} // SHIELD

fn chunk_bytes(scope: &mut v8::PinScope, chunk: v8::Local<v8::Value>) -> Option<Vec<u8>> { // SHIELD
    if chunk.is_string() { // SHIELD
        return Some(chunk.to_rust_string_lossy(scope).into_bytes()); // SHIELD
    } // SHIELD
    let view = match v8::Local::<v8::ArrayBuffer>::try_from(chunk) { // SHIELD
        Ok(buffer) => { // SHIELD
            let len = buffer.byte_length(); // SHIELD
            v8::Uint8Array::new(scope, buffer, 0, len)?.into() // SHIELD
        } // SHIELD
        Err(_) => chunk, // SHIELD
    }; // SHIELD
    view_bytes(view) // SHIELD
}

pub(super) fn op_tcp_write(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    rv: v8::ReturnValue<v8::Value>,
) {
    let Some(bytes) = chunk_bytes(scope, args.get(1)) else { // SHIELD
        let message = v8::String::new(scope, NOT_BYTES).unwrap(); // SHIELD
        let exception = v8::Exception::type_error(scope, message);
        scope.throw_exception(exception);
        return;
    };
    let size = bytes.len(); // SHIELD
    let bytes_of_it = number(scope, size as f64); // SHIELD
    if size == 0 { // SHIELD
        return array(scope, rv, &[bytes_of_it]); // SHIELD
    } // SHIELD
    let Some(socket) = used(scope, &args) else { // SHIELD
        let values = [bytes_of_it, over(scope, &LetGo::default().text())]; // SHIELD
        return array(scope, rv, &values); // SHIELD
    }; // SHIELD
    if let Err(why) = event_of(scope, Some(socket.owner)) { // SHIELD
        refuse(scope, socket.number); // SHIELD
        return throw(scope, &why); // SHIELD
    } // SHIELD
    let place = with_socket(scope, &args, |socket| socket.waiting.take(size)); // SHIELD
    let place = match place.unwrap_or_else(|| Err(LetGo::default().text())) { // SHIELD
        Ok(place) => place, // SHIELD
        Err(why) => { // SHIELD
            let state = actor_runtime_state(scope);
            state.tcp.cut_off(socket.number, &why); // SHIELD
            let values = [bytes_of_it, text(scope, &why)]; // SHIELD
            return array(scope, rv, &values); // SHIELD
        } // SHIELD
    }; // SHIELD
    let (done, written) = oneshot::channel(); // SHIELD
    let (written, answered) = in_order(socket.last_answer.clone(), answer_of(written, ())); // SHIELD
    let (event, written) = match start(scope, ITS_OWN, Some(&socket), &socket.let_go, written) { // SHIELD
        Ok(started) => started, // SHIELD
        Err(why) => return throw(scope, &why), // SHIELD
    }; // SHIELD
    let entry = TcpEntry::Write { // SHIELD
        gate: ask_gate(scope, &event), // SHIELD
        bytes: Bytes::from_owner(Chunk { // SHIELD
            bytes, // SHIELD
            _place: place, // SHIELD
        }), // SHIELD
        done, // SHIELD
    }; // SHIELD
    let writer = writer(scope); // SHIELD
    let is_another = with_socket(scope, &args, |socket| { // SHIELD
        socket.put(entry, answered); // SHIELD
        socket.last_event() != writer // SHIELD
    }); // SHIELD
    if is_another == Some(true) { // SHIELD
        let state = actor_runtime_state(scope);
        let writer = writer.map(|event| Writer::new(&state, event)); // SHIELD
        with_socket(scope, &args, |socket| socket.last_writer = writer); // SHIELD
    } // SHIELD
    array(scope, rv, &[bytes_of_it, written]); // SHIELD
} // SHIELD

pub(super) fn op_tcp_end( // SHIELD
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let Some(socket) = used(scope, &args) else { // SHIELD
        return rv.set(over(scope, &LetGo::default().text())); // SHIELD
    }; // SHIELD
    let (done, ended) = oneshot::channel(); // SHIELD
    let (ended, answered) = in_order(socket.last_answer.clone(), answer_of(ended, ())); // SHIELD
    let (event, ended) = match start(scope, ITS_OWN, Some(&socket), &socket.let_go, ended) { // SHIELD
        Ok(started) => started, // SHIELD
        Err(why) => return rv.set(text(scope, &why)), // SHIELD
    }; // SHIELD
    if event.cell().is_some_and(|cell| runs(&cell)) { // SHIELD
        if let Ok(ended) = ended.try_cast::<v8::Promise>() { // SHIELD
            event.register_wait_until(v8::Global::new(scope, ended)); // SHIELD
        } // SHIELD
    } // SHIELD
    let gate = ask_gate(scope, &event); // SHIELD
    let entry = TcpEntry::End { gate, done }; // SHIELD
    with_socket(scope, &args, |socket| { // SHIELD
        socket.put(entry, answered); // SHIELD
        socket.last_writer = None; // SHIELD
    }); // SHIELD
    rv.set(ended); // SHIELD
}

pub(super) fn op_tcp_starttls(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    rv: v8::ReturnValue<v8::Value>,
) {
    let server_name = args.get(1).to_rust_string_lossy(scope); // SHIELD
    let state = actor_runtime_state(scope);
    let Some(old) = used(scope, &args) else { // SHIELD
        let why = LetGo::default().text(); // SHIELD
        let values = [number(scope, 0.0), over(scope, &why), over(scope, &why)]; // SHIELD
        return array(scope, rv, &values); // SHIELD
    }; // SHIELD
    let unread = with_socket(scope, &args, |socket| { // SHIELD
        socket.reads.as_ref().map(|reads| reads.pieces.clone()) // SHIELD
    }); // SHIELD
    let (flushed, left) = oneshot::channel(); // SHIELD
    let (next, socket) = TcpSide::new(); // SHIELD
    let (left, answered) = in_order(old.last_answer.clone(), answer_of(left, unread)); // SHIELD
    let started = start(scope, ITS_OWN, Some(&old), &old.let_go, left).and_then(|(event, left)| { // SHIELD
        let opened = answer_of(socket.opened, ()); // SHIELD
        let (_, opened) = start(scope, ITS_OWN, Some(&old), &old.let_go, opened)?; // SHIELD
        Ok((event, left, opened)) // SHIELD
    }); // SHIELD
    let (event, left, opened) = match started { // SHIELD
        Ok(started) => started, // SHIELD
        Err(why) => return throw(scope, &why), // SHIELD
    }; // SHIELD
    let gate = ask_gate(scope, &event); // SHIELD
    let named = { // SHIELD
        let mut table = state.tcp.0.lock().unwrap(); // SHIELD
        let Some(mut old) = table.open.remove(&old.number) else { // SHIELD
            return; // SHIELD
        }; // SHIELD
        let entry = TcpEntry::Upgrade { // SHIELD
            caller: event.host_request(), // SHIELD
            gate, // SHIELD
            server_name, // SHIELD
            flushed, // SHIELD
            next, // SHIELD
        }; // SHIELD
        old.put(entry, answered); // SHIELD
        table.add(Socket { // SHIELD
            reads: Some(Reads::new(socket.reads)), // SHIELD
            ended: socket.ended, // SHIELD
            ..old // SHIELD
        }) // SHIELD
    }; // SHIELD
    let values = [number(scope, named.into()), left, opened]; // SHIELD
    array(scope, rv, &values); // SHIELD
} // SHIELD

pub(super) fn op_tcp_closed( // SHIELD
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let known = args.get(1).is_true(); // SHIELD
    let ended = with_socket(scope, &args, |socket| socket.ended.clone()); // SHIELD
    let (Some(mut ended), Some(socket)) = (ended, used(scope, &args)) else { // SHIELD
        return rv.set(over(scope, &LetGo::default().text())); // SHIELD
    }; // SHIELD
    let closed = async move { // SHIELD
        let told = |end: &TcpEnd| match end { // SHIELD
            TcpEnd::Open => false, // SHIELD
            TcpEnd::Done => !known, // SHIELD
            TcpEnd::Failed(_) => true, // SHIELD
        }; // SHIELD
        match ended.wait_for(told).await.as_deref() { // SHIELD
            Ok(TcpEnd::Failed(why)) => Some(Err(why.clone())), // SHIELD
            Ok(_) => Some(Ok(String::new().into())), // SHIELD
            Err(_) => None,
        }
    };
    let started = start(scope, ITS_OWN, Some(&socket), &socket.let_go, closed); // SHIELD
    rv.set(started.map_or_else(|why| rejected_promise(scope, &why), |(_, closed)| closed)); // SHIELD
} // SHIELD

pub(super) fn op_tcp_refusal( // SHIELD
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    rv: v8::ReturnValue<v8::Value>,
) {
    let Some(socket) = used(scope, &args) else { // SHIELD
        if args.get(0).uint32_value(scope) != Some(0) { // SHIELD
            let why = text(scope, &LetGo::default().text()); // SHIELD
            array(scope, rv, &[why, why]); // SHIELD
        } // SHIELD
        return; // SHIELD
    }; // SHIELD
    if let Err(why) = event_of(scope, Some(socket.owner)) { // SHIELD
        let ends = !args.get(1).is_true() && refuse(scope, socket.number); // SHIELD
        let ends = if ends { // SHIELD
            socket.let_go.text() // SHIELD
        } else {
            String::new()
        };
        let values = [text(scope, &why), text(scope, &ends)]; // SHIELD
        array(scope, rv, &values); // SHIELD
    } // SHIELD
} // SHIELD

pub(super) fn op_tcp_let_go( // SHIELD
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    _rv: v8::ReturnValue<v8::Value>,
) {
    let number = args.get(0).uint32_value(scope).unwrap_or_default(); // SHIELD
    let state = actor_runtime_state(scope);
    let socket = state.tcp.0.lock().unwrap().open.remove(&number); // SHIELD
    drop(socket); // SHIELD
} // SHIELD

pub(super) fn op_tcp_cancel( // SHIELD
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    _rv: v8::ReturnValue<v8::Value>,
) {
    with_socket(scope, &args, |socket| socket.reads = None); // SHIELD
} // SHIELD

pub(super) fn op_tcp_abort( // SHIELD
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    _rv: v8::ReturnValue<v8::Value>,
) {
    let number = args.get(0).uint32_value(scope).unwrap_or_default(); // SHIELD
    let state = actor_runtime_state(scope);
    let socket = state.tcp.0.lock().unwrap().open.remove(&number); // SHIELD
    if let Some(socket) = socket { // SHIELD
        socket.connection.abort(); // SHIELD
    } // SHIELD
} // SHIELD
