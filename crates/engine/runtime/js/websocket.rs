// Lines that end in "SHIELD" are new or changed by Reactive Technologies LLC,
// Copyright 2026. What is new in them is under the PolyForm Shield License 1.0.0
// only: see LICENSE at the top of the repository. The other lines stay under the
// licenses that NOTICE and THIRD-PARTY-NOTICES.txt name.

use super::*;
pub use crate::ws_registry::*;

#[derive(Default)]
pub(super) struct WsCapture {
    frames: WsBatch,
    promise: Option<v8::Global<v8::Promise>>,
}

const NO_SOCKET: &str = "this WebSocket is not open"; // SHIELD

#[derive(Default)]
pub(super) struct SocketIds(Mutex<GivenIds>); // SHIELD

#[derive(Default)]
struct GivenIds { // SHIELD
    blocks: Vec<std::ops::Range<u64>>, // SHIELD
    next: u64, // SHIELD
} // SHIELD

impl SocketIds { // SHIELD
    const BLOCK: u64 = 64; // SHIELD

    fn next(&self) -> u64 { // SHIELD
        let mut given = self.0.lock().unwrap(); // SHIELD
        let used_up = given.blocks.last().is_none_or(|last| last.end == given.next); // SHIELD
        if used_up { // SHIELD
            let block = ws_next_ids(Self::BLOCK); // SHIELD
            given.next = block.start; // SHIELD
            match given.blocks.last_mut() { // SHIELD
                Some(last) if last.end == block.start => last.end = block.end, // SHIELD
                _ => given.blocks.push(block), // SHIELD
            } // SHIELD
        } // SHIELD
        given.next += 1; // SHIELD
        given.next - 1 // SHIELD
    } // SHIELD

    fn gave(&self, id: u64) -> bool { // SHIELD
        let given = self.0.lock().unwrap(); // SHIELD
        let later = given.blocks.partition_point(|block| block.start <= id); // SHIELD
        let block = given.blocks[..later].last(); // SHIELD
        id < given.next && block.is_some_and(|block| block.contains(&id)) // SHIELD
    } // SHIELD
} // SHIELD

fn socket_made(scope: &mut v8::PinScope, id: v8::Local<v8::Value>) -> Option<u64> { // SHIELD
    let id = id.integer_value(scope).unwrap_or(0).max(0) as u64; // SHIELD
    actor_runtime_state(scope)
        .socket_ids
        .gave(id)
        .then_some(id) // SHIELD
        .or_else(|| socket_of(scope, id).filter(|held| *held).map(|_| id)) // SHIELD
} // SHIELD

fn socket_held(scope: &mut v8::PinScope, id: v8::Local<v8::Value>) -> Option<u64> { // SHIELD
    let id = id.integer_value(scope).unwrap_or(0).max(0) as u64; // SHIELD
    let held = match socket_of(scope, id) { // SHIELD
        Some(held) => held, // SHIELD
        None => actor_runtime_state(scope).socket_ids.gave(id), // SHIELD
    }; // SHIELD
    if !held { // SHIELD
        tracing::debug!(ws_id = id, "dropped a call on a closed WebSocket"); // SHIELD
    } // SHIELD
    held.then_some(id) // SHIELD
} // SHIELD

fn socket_used( // SHIELD
    scope: &mut v8::PinScope,
    id: v8::Local<v8::Value>,
) -> Result<Option<u64>, &'static str> { // SHIELD
    let named = id.integer_value(scope).unwrap_or(0).max(0) as u64; // SHIELD
    ws_used_by_its_own(scope, named)?; // SHIELD
    Ok(socket_held(scope, id)) // SHIELD
} // SHIELD

fn socket_of(scope: &mut v8::PinScope, id: u64) -> Option<bool> { // SHIELD
    let owner = { // SHIELD
        let registry = ws_registry();
        let registry = registry.lock().unwrap();
        registry.metadata.get(&id)?.scope.clone() // SHIELD
    }; // SHIELD
    Some(if owner.is_empty() { // SHIELD
        actor_runtime_state(scope).socket_ids.gave(id) // SHIELD
    } else { // SHIELD
        running_instance(scope).is_some_and(|own| own.scope == owner) // SHIELD
    }) // SHIELD
} // SHIELD

fn socket_owner(scope: &mut v8::PinScope, named: v8::Local<v8::Value>) -> Result<(String, u64), String> { // SHIELD
    let cell = named.to_rust_string_lossy(scope); // SHIELD
    if cell.is_empty() {
        return Ok((cell, 0)); // SHIELD
    } // SHIELD
    match running_instance(scope).filter(|own| own.scope == cell) { // SHIELD
        Some(own) => Ok((cell, own.id())), // SHIELD
        None => Err("a WebSocket belongs to the Durable Object that opens it".to_string()), // SHIELD
    } // SHIELD
} // SHIELD

fn prepare_worker_websocket_handoff(scope: &mut v8::PinScope, id: u64) { // SHIELD
    let (inbound, receiver) = ws_pull_channel();
    ws_pull_register(id, receiver);
    ws_register_outbound(id, "", 0, None); // SHIELD
    ws_track_request_socket(scope, id); // SHIELD
    let registry = ws_registry();
    let replaced = registry.lock().unwrap().worker_handoffs.insert(id, inbound);
    drop(replaced);
}

pub(super) fn transfer_worker_websocket_handoff(id: u64) -> Option<WorkerWebSocket> {
    let inbound = ws_registry().lock().unwrap().worker_handoffs.remove(&id)?;
    current_context()
        .sockets
        .lock()
        .unwrap()
        .retain(|opened| *opened != id);
    let hold = crate::pool::current_slot().map(|slot| slot.hold_worker_socket()); // SHIELD
    Some(WorkerWebSocket { id, inbound, hold }) // SHIELD
}

pub(super) fn ws_close_request_sockets(opened: Vec<u64>) {
    for id in opened {
        let registry = ws_registry();
        let handoff = registry.lock().unwrap().worker_handoffs.remove(&id);
        drop(handoff);
        let open = !ws_dial_unanswered(id) && { // SHIELD
            let registry = ws_registry();
            let registry = registry.lock().unwrap();
            if ws_host().is_some() { // SHIELD
                registry
                    .metadata
                    .get(&id)
                    .is_some_and(|meta| !meta.close_sent && !meta.ended) // SHIELD
            } else { // SHIELD
                registry.outputs.contains_key(&id) // SHIELD
            } // SHIELD
        }; // SHIELD
        if open {
            ws_emit(
                &current_context(),
                id,
                WsOut::Close(1001, "request ended".into()),
            );
        }
        ws_pull_unregister(id);
        ws_unregister(id);
    }
}

fn ws_track_request_socket(scope: &mut v8::PinScope, id: u64) { // SHIELD
    event_context(scope).sockets.lock().unwrap().push(id); // SHIELD
}

pub(super) fn ws_capture_begin() {
    current_context()
        .ws_capture
        .lock()
        .unwrap()
        .push(WsCapture::default());
}

pub(super) fn ws_capture_set_promise(context: &IoContext, promise: v8::Global<v8::Promise>) {
    context
        .ws_capture
        .lock()
        .unwrap()
        .last_mut()
        .expect("a WebSocket handler has an active capture")
        .promise = Some(promise);
}

pub(super) fn ws_capture_take() -> WsBatch {
    let frames = current_context() // SHIELD
        .ws_capture
        .lock()
        .unwrap()
        .pop()
        .unwrap_or_default()
        .frames;
    if ws_host().is_some() { // SHIELD
        let request = current_context().host_request(); // SHIELD
        ws_host_frames(request, frames.into_host_frames(), None); // SHIELD
        return WsBatch::default(); // SHIELD
    } // SHIELD
    frames // SHIELD
} // SHIELD

fn ws_host_ticket( // SHIELD
    gate: EgressGate,
    channel: cellobjects_engine_logic::Channel, // SHIELD
) -> std::result::Result<crate::engine_api::GateTicket, String> { // SHIELD
    match gate { // SHIELD
        EgressGate::NoCell => Ok(crate::engine_api::GateTicket { // SHIELD
            channel, // SHIELD
            save: None, // SHIELD
            observed: None,
            epoch: None,
        }),
        EgressGate::Wrote(save, channel, _) => Ok(crate::engine_api::GateTicket { // SHIELD
            channel, // SHIELD
            epoch: Some(save.epoch()), // SHIELD
            save: Some(save), // SHIELD
            observed: None,
        }),
        EgressGate::ReadOnly(_, channel, observed, epoch, _) => Ok(crate::engine_api::GateTicket { // SHIELD
            channel, // SHIELD
            save: None, // SHIELD
            observed, // SHIELD
            epoch, // SHIELD
        }), // SHIELD
        EgressGate::Unpersisted(error) => Err(error), // SHIELD
        EgressGate::Facet(..) => { // SHIELD
            Err("the host does not carry the WebSockets of a Durable Object facet".to_string()) // SHIELD
        } // SHIELD
        EgressGate::AfterWrites(..) => unreachable!("`with_egress_gate` waits for the writes"), // SHIELD
    } // SHIELD
} // SHIELD

fn ws_host_send_gated( // SHIELD
    context: &IoContext,
    frames: Vec<(u64, WsOut)>, // SHIELD
    channel: cellobjects_engine_logic::Channel, // SHIELD
) { // SHIELD
    let request = context.host_request(); // SHIELD
    with_egress_gate(context, channel, move |gate| { // SHIELD
        ws_host_frames_behind(request, frames, ws_host_ticket(gate, channel), channel); // SHIELD
    }); // SHIELD
} // SHIELD

fn ws_host_frames_behind( // SHIELD
    request: Option<RequestId>, // SHIELD
    frames: Vec<(u64, WsOut)>, // SHIELD
    ticket: std::result::Result<crate::engine_api::GateTicket, String>, // SHIELD
    channel: cellobjects_engine_logic::Channel, // SHIELD
) { // SHIELD
    match ticket { // SHIELD
        Ok(ticket) => ws_host_frames(request, frames, Some(ticket)), // SHIELD
        Err(error) => {
            tracing::warn!(%error, "closing WebSockets whose frames no proof can cover"); // SHIELD
            let mut closing: Vec<u64> = frames.iter().map(|(id, _)| *id).collect(); // SHIELD
            closing.dedup(); // SHIELD
            let closes = closing // SHIELD
                .into_iter()
                .map(|id| {
                    (
                        id,
                        WsOut::Close(
                            1011,
                            "cellobjects could not prove the write behind this message durable"
                                .to_string(),
                        ),
                    )
                })
                .collect();
            let ticket = crate::engine_api::GateTicket { // SHIELD
                channel, // SHIELD
                save: None, // SHIELD
                observed: None,
                epoch: None,
            };
            ws_host_frames(request, closes, Some(ticket)); // SHIELD
        } // SHIELD
    } // SHIELD
} // SHIELD

fn ws_host_flush_captured(context: &IoContext, id: u64) { // SHIELD
    let Some(runtime_state) = context // SHIELD
        .continuation
        .as_ref()
        .and_then(|(_, runtime_state)| runtime_state.upgrade())
    else {
        return;
    };
    let touched: Vec<Arc<IoContext>> = runtime_state // SHIELD
        .ws_capture_touched
        .lock()
        .unwrap()
        .iter()
        .filter_map(std::sync::Weak::upgrade) // SHIELD
        .collect(); // SHIELD
    for other in touched { // SHIELD
        let frames = { // SHIELD
            let mut capture = other.ws_capture.lock().unwrap(); // SHIELD
            let Some(pending) = capture.last_mut() else { // SHIELD
                continue; // SHIELD
            }; // SHIELD
            if !pending.frames.holds_for_host(id) { // SHIELD
                continue; // SHIELD
            }
            std::mem::take(&mut pending.frames).into_host_frames() // SHIELD
        }; // SHIELD
        ws_host_send_gated(&other, frames, cellobjects_engine_logic::Channel::WsHibernatable); // SHIELD
    } // SHIELD
} // SHIELD

fn ws_emit_to_host(context: &Arc<IoContext>, id: u64, out: WsOut) { // SHIELD
    let channel = ws_channel(id); // SHIELD
    {
        let mut capture = context.ws_capture.lock().unwrap();
        if !capture.is_empty() && channel == cellobjects_engine_logic::Channel::WsHibernatable { // SHIELD
            capture.last_mut().unwrap().frames.capture_for_host(id, out); // SHIELD
            ws_capture_touch(context); // SHIELD
            return; // SHIELD
        } // SHIELD
    } // SHIELD
    ws_host_flush_captured(context, id); // SHIELD
    ws_host_send_gated(context, vec![(id, out)], channel); // SHIELD
} // SHIELD

fn ws_capture_touch(context: &Arc<IoContext>) { // SHIELD
    let runtime_state = context
        .continuation
        .as_ref()
        .and_then(|(_, runtime_state)| runtime_state.upgrade())
        .expect("a WebSocket capture belongs to a live tracked context");
    let mut touched = runtime_state.ws_capture_touched.lock().unwrap();
    if !touched.iter().any(|candidate| {
        candidate
            .upgrade()
            .is_some_and(|candidate| Arc::ptr_eq(&candidate, context))
    }) {
        touched.push(Arc::downgrade(context));
    }
}

pub(super) fn ws_capture_discard(context: &IoContext) {
    if let Some(capture) = context.ws_capture.lock().unwrap().pop() {
        capture.frames.discard();
    }
}

fn ws_capture_flush(tc: &mut v8::PinScope, context: &IoContext) {
    {
        let capture = context.ws_capture.lock().unwrap(); // SHIELD
        let Some(pending) = capture.last() else {
            return;
        };
        let Some(promise) = pending.promise.as_ref() else {
            return;
        };
        match v8::Local::new(tc, promise).state() {
            v8::PromiseState::Pending => {}
            v8::PromiseState::Fulfilled | v8::PromiseState::Rejected => return, // SHIELD
        } // SHIELD
    } // SHIELD
    ws_capture_release(context); // SHIELD
} // SHIELD

pub(super) fn ws_capture_release(context: &IoContext) { // SHIELD
    let frames = {
        let mut capture = context.ws_capture.lock().unwrap();
        let Some(pending) = capture.last_mut() else { // SHIELD
            return; // SHIELD
        }; // SHIELD
        if pending.frames.is_empty() {
            return;
        }
        std::mem::take(&mut pending.frames)
    };
    let channel = cellobjects_engine_logic::Channel::WsHibernatable; // SHIELD
    if ws_host().is_some() { // SHIELD
        ws_host_send_gated(context, frames.into_host_frames(), channel); // SHIELD
        return; // SHIELD
    } // SHIELD
    let gate = egress_gate_request(context, channel); // SHIELD
    asyncrt::op_handle().spawn(async move {
        let held = await_egress_gate(gate).await;
        frames.release(held);
    });
}

pub(super) fn ws_capture_flush_touched(tc: &mut v8::PinScope, runtime_state: &ActorRuntimeState) {
    let touched = std::mem::take(&mut *runtime_state.ws_capture_touched.lock().unwrap());
    for context in touched.into_iter().filter_map(|context| context.upgrade()) {
        ws_capture_flush(tc, &context);
    }
}

fn ws_emit(context: &Arc<IoContext>, id: u64, out: WsOut) {
    if ws_host().is_some() { // SHIELD
        return ws_emit_to_host(context, id, out); // SHIELD
    } // SHIELD
    let mut capture = context.ws_capture.lock().unwrap();
    if !capture.is_empty() && ws_channel(id) == cellobjects_engine_logic::Channel::WsHibernatable { // SHIELD
        capture.last_mut().unwrap().frames.capture(id, out);
        let runtime_state = context
            .continuation
            .as_ref()
            .and_then(|(_, runtime_state)| runtime_state.upgrade())
            .expect("a WebSocket capture belongs to a live tracked context");
        let mut touched = runtime_state.ws_capture_touched.lock().unwrap();
        if !touched.iter().any(|candidate| {
            candidate
                .upgrade()
                .is_some_and(|candidate| Arc::ptr_eq(&candidate, context))
        }) {
            touched.push(Arc::downgrade(context));
        }
        return;
    }
    drop(capture);
    let gate = egress_gate_request(context, ws_channel(id));
    let flush = ws_flush_state();
    let registry = ws_registry();
    let Some(flushing) =
        flush.emit_or_defer(&registry, std::iter::once((id, out)), gate.is_gated())
    else {
        return;
    };
    asyncrt::op_handle().spawn(async move {
        let held = await_egress_gate(gate).await;
        flushing.release(&registry, held);
    });
}

pub(super) const ANOTHER_OBJECT: &str = // SHIELD
    "Cannot perform I/O on behalf of a different Durable Object. I/O objects \
     (such as streams, request/response bodies, and others) created in the context of one Durable \
     Object cannot be accessed from a different Durable Object in the same isolate. This is a \
     limitation of Cloudflare Workers which allows us to improve overall performance. (I/O type: \
     WebSocket)"; // SHIELD for lines 423-427
pub(super) const ANOTHER_REQUEST: &str = "Cannot perform I/O on behalf of a different request. I/O objects (such \
     as streams, request/response bodies, and others) created in the context of one request handler \
     cannot be accessed from a different request's handler. This is a limitation of Cloudflare \
     Workers which allows us to improve overall performance. (I/O type: WebSocket)"; // SHIELD for lines 428-431

fn ws_used_by_its_own(scope: &mut v8::PinScope, id: u64) -> Result<(), &'static str> { // SHIELD
    let running = current_cell_event(&event_context(scope)).map(|frame| frame.storage); // SHIELD
    let registry = ws_registry();
    let registry = registry.lock().unwrap();
    let Some(meta) = registry // SHIELD
        .metadata // SHIELD
        .get(&id)
        .filter(|meta| !meta.scope.is_empty()) // SHIELD
    else {
        return Ok(());
    };
    match running { // SHIELD
        Some(cell) if cell == meta.scope => Ok(()), // SHIELD
        Some(_) => Err(ANOTHER_OBJECT), // SHIELD
        None => Err(ANOTHER_REQUEST), // SHIELD
    } // SHIELD
} // SHIELD

pub(super) fn op_ws_request_context( // SHIELD
    scope: &mut v8::PinScope,
    _args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let id = event_context(scope).id; // SHIELD
    rv.set(v8::Number::new(scope, id as f64).into());
}

pub(super) fn op_ws_check_owner( // SHIELD
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    _rv: v8::ReturnValue<v8::Value>,
) {
    let id = args
        .get(0)
        .to_integer(scope)
        .map(|n| n.value() as u64)
        .unwrap_or(0);
    if let Err(refusal) = ws_used_by_its_own(scope, id) { // SHIELD
        loader_throw(scope, refusal); // SHIELD
    } // SHIELD
} // SHIELD

fn accepted_by_its_own(scope: &mut v8::PinScope, cell: &str) -> Result<(), &'static str> { // SHIELD
    match running_instance(scope) { // SHIELD
        Some(own) if own.scope == cell => Ok(()), // SHIELD
        Some(_) => Err(ANOTHER_OBJECT), // SHIELD
        None => Err(ANOTHER_REQUEST), // SHIELD
    } // SHIELD
}

pub(super) fn op_ws_send(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    _rv: v8::ReturnValue<v8::Value>,
) {
    let id = match socket_used(scope, args.get(0)) { // SHIELD
        Ok(Some(id)) => id, // SHIELD
        Ok(None) => return,
        Err(refusal) => return loader_throw(scope, refusal), // SHIELD
    }; // SHIELD
    let data = args.get(1).to_rust_string_lossy(scope);
    ws_emit(&event_context(scope), id, WsOut::Text(data));
}
pub(super) fn op_ws_send_binary(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    _rv: v8::ReturnValue<v8::Value>,
) {
    let id = match socket_used(scope, args.get(0)) { // SHIELD
        Ok(Some(id)) => id, // SHIELD
        Ok(None) => return,
        Err(refusal) => return loader_throw(scope, refusal), // SHIELD
    }; // SHIELD
    let data = view_bytes(args.get(1)).unwrap_or_default();
    ws_emit(&event_context(scope), id, WsOut::Binary(data));
}
pub(super) fn op_ws_close(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    _rv: v8::ReturnValue<v8::Value>,
) {
    let id = match socket_used(scope, args.get(0)) { // SHIELD
        Ok(Some(id)) => id, // SHIELD
        Ok(None) => return,
        Err(refusal) => return loader_throw(scope, refusal), // SHIELD
    }; // SHIELD
    let code = args.get(1).uint32_value(scope).unwrap_or(1000) as u16;
    let reason = args.get(2).to_rust_string_lossy(scope);
    if let Some(meta) = ws_registry().lock().unwrap().metadata.get_mut(&id) {
        meta.close_sent = true; // SHIELD
    } // SHIELD
    ws_emit(&event_context(scope), id, WsOut::Close(code, reason));
}

pub(super) fn op_ws_dial_scope( // SHIELD
    scope: &mut v8::PinScope,
    _args: v8::FunctionCallbackArguments,
    rv: v8::ReturnValue<v8::Value>,
) {
    let cell = event_context(scope).cell().unwrap_or_default(); // SHIELD
    v8_strings::answer(scope, rv, &cell); // SHIELD
} // SHIELD

pub(super) fn op_ws_ended( // SHIELD
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    _rv: v8::ReturnValue<v8::Value>,
) {
    let Some(id) = socket_made(scope, args.get(0)) else { // SHIELD
        return;
    };
    if let Some(meta) = ws_registry().lock().unwrap().metadata.get_mut(&id) {
        meta.ended = true; // SHIELD
    } // SHIELD
}
pub(super) fn op_ws_alloc(
    scope: &mut v8::PinScope,
    _args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let id = actor_runtime_state(scope).socket_ids.next(); // SHIELD
    rv.set(v8::Number::new(scope, id as f64).into());
}

pub(super) fn op_ws_prepare_worker_handoff(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    _rv: v8::ReturnValue<v8::Value>,
) {
    let Some(id) = socket_made(scope, args.get(0)) else { // SHIELD
        return;
    };
    prepare_worker_websocket_handoff(scope, id); // SHIELD
}
fn dialing_facet(scope: &mut v8::PinScope, cell: &str) -> Result<Option<FacetSocket>, String> {
    if cell.is_empty() {
        return Ok(None);
    }
    let Some(EgressFrame {
        storage,
        root: Some(root),
        ..
    }) = current_cell_event(&event_context(scope))
    else {
        return Ok(None);
    };
    if storage != cell {
        return Err(format!(
            "websocket: the socket names {cell}, but the running Durable Object facet is {storage}"
        ));
    }
    let opening = storage::facet_opening(&storage).ok_or(
        "websocket: the Durable Object facet that opened this socket is no longer running",
    )?;
    Ok(Some(FacetSocket {
        root: root.cell,
        stream: root.stream,
        epoch: root.epoch,
        opening,
    }))
}

pub(super) fn op_ws_upgrade(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    rv: v8::ReturnValue<v8::Value>,
) {
    if let Some(refusal) = tcp::refused_at_top_level() { // SHIELD
        return loader_throw(scope, refusal); // SHIELD
    } // SHIELD
    let Some(id) = socket_made(scope, args.get(0)) else { // SHIELD
        return loader_throw(scope, NO_SOCKET); // SHIELD
    }; // SHIELD
    let owner = match socket_owner(scope, args.get(1)) { // SHIELD
        Ok(owner) => owner, // SHIELD
        Err(error) => return loader_throw(scope, &error),
    };
    let url = args.get(2).to_rust_string_lossy(scope);
    let pairs: Vec<(String, String)> = match from_js::value(scope, args.get(3)) { // SHIELD
        Ok(pairs) => pairs, // SHIELD
        Err(error) => {
            return loader_throw(
                scope,
                &format!("WebSocket: the headers are not a name/value list: {error}"), // SHIELD
            ) // SHIELD
        } // SHIELD
    }; // SHIELD
    let mut protocols = Vec::new(); // SHIELD
    let mut headers = Vec::new(); // SHIELD
    for (name, value) in pairs { // SHIELD
        if name.eq_ignore_ascii_case("sec-websocket-protocol") { // SHIELD
            protocols.extend( // SHIELD
                value // SHIELD
                    .split(',')
                    .map(str::trim)
                    .filter(|protocol| !protocol.is_empty()) // SHIELD
                    .map(str::to_string),
            );
        } else {
            headers.push((name, value)); // SHIELD
        } // SHIELD
    } // SHIELD
    dial(scope, rv, id, owner, url, protocols, headers, true); // SHIELD
}

#[allow(clippy::too_many_arguments)]
fn dial(
    scope: &mut v8::PinScope,
    mut rv: v8::ReturnValue<v8::Value>,
    id: u64,
    (cell, instance): (String, u64), // SHIELD
    url: String, // SHIELD
    protocols: Vec<String>, // SHIELD
    headers: Vec<(String, String)>,
    want_response: bool, // SHIELD
) {
    match &actor_runtime_state(scope).egress {
        EgressPolicy::Deny => {
            return loader_throw(
                scope,
                "This worker is not permitted to access the internet via global functions.",
            );
        }
        EgressPolicy::Channel => {} // SHIELD
        EgressPolicy::Broker(_) => {
            return loader_throw(
                scope,
                "A globalOutbound Fetcher cannot broker WebSockets in cellobjects.",
            );
        }
    }
    match dialing_facet(scope, &cell) { // SHIELD
        Ok(None) => {}
        Ok(Some(_)) => { // SHIELD
            return loader_throw(
                scope,
                "the host does not carry the WebSockets of a Durable Object facet", // SHIELD
            )
        }
        Err(error) => return loader_throw(scope, &error),
    }
    if outbound_ws_tx().is_none() { // SHIELD
        return loader_throw(
            scope,
            "Outbound WebSockets are not supported by cellobjects-engine yet.", // SHIELD
        ); // SHIELD
    } // SHIELD
    let event = event_context(scope); // SHIELD
    if let Err(error) = charge_subrequest(scope) { // SHIELD
        return loader_throw(scope, &error);
    }
    ws_register_outbound(id, &cell, instance, None); // SHIELD
    let pull = cell.is_empty().then(|| {
        let (pull_tx, pull_rx) = ws_pull_channel();
        ws_pull_register(id, pull_rx);
        ws_track_request_socket(scope, id); // SHIELD
        pull_tx // SHIELD
    }); // SHIELD
    ws_dial_started(id); // SHIELD
    let gate = egress_gate_request(&event, cellobjects_engine_logic::Channel::WsSelf); // SHIELD
    let (tx, rx) = tokio::sync::oneshot::channel();
    let request = OutboundWsReq { // SHIELD
        caller: event.host_request(), // SHIELD
        scope: cell,
        id,
        url,
        protocols,
        pull,
        headers,
        want_response,
        target: None,
        facet: None,
        reply: tx,
    };
    let answers = answer_bodies(scope); // SHIELD
    let async_id = asyncrt::enqueue(async move {
        let sent = crate::host_channels::send_after_gate( // SHIELD
            await_egress_gate(gate),
            || crate::host_channels::OUTBOUND_WS_TX.get(), // SHIELD
            request, // SHIELD
            "the engine's egress is gone", // SHIELD
        ) // SHIELD
        .await; // SHIELD
        let opened = match sent { // SHIELD
            Ok(()) => match rx.await { // SHIELD
                Ok(opened) => opened.map_err(|error| format!("{error:#}")), // SHIELD
                Err(_) => Err("the node did not answer the WebSocket's dial".to_string()), // SHIELD
            },
            Err(error) => Err(error),
        };
        match opened { // SHIELD
            Ok(OutboundWsOpen { // SHIELD
                declined: Some(declined),
                ..
            }) => {
                ws_pull_unregister(id);
                ws_unregister(id);
                let response = encode_http_response(declined.response, false, &answers)?; // SHIELD
                Ok(serde_json::json!({
                    "upgraded": false,
                    "response": response, // SHIELD
                }) // SHIELD
                .to_string())
            }
            Ok(open) if want_response => { // SHIELD
                ws_dial_opened(id); // SHIELD
                Ok(serde_json::json!({
                    "upgraded": true,
                    "protocol": open.protocol.unwrap_or_default(),
                })
                .to_string())
            }
            Ok(open) => {
                ws_dial_opened(id); // SHIELD
                Ok(open.protocol.unwrap_or_default()) // SHIELD
            } // SHIELD
            Err(error) => {
                ws_pull_unregister(id);
                ws_unregister(id);
                Err(error)
            }
        }
    });
    rv.set(promise_for(scope, async_id));
}

pub(super) fn op_ws_next(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let made = socket_made(scope, args.get(0)); // SHIELD
    let queue = made.and_then(|id| ws_pull().lock().unwrap().get(&id).cloned()); // SHIELD
    let id = made.unwrap_or(0); // SHIELD
    let tracked = event_context(scope).sockets.lock().unwrap().contains(&id); // SHIELD
    let pull = async move { // SHIELD
        let Some(queue) = queue else {
            return Ok(WsPull::Close(1006, "socket is not registered".into(), false).encode());
        };
        let mut queue = queue.lock().await;
        let frame = queue // SHIELD
            .recv()
            .await
            .unwrap_or_else(|| WsPull::Close(1006, String::new(), false)); // SHIELD
        if let WsPull::Close(..) = frame { // SHIELD
            ws_mark_ended(id); // SHIELD
        } // SHIELD
        ws_taken( // SHIELD
            id, // SHIELD
            match frame { // SHIELD
                WsPull::Close(..) => WsTakenKind::Close, // SHIELD
                _ => WsTakenKind::Message, // SHIELD
            }, // SHIELD
        ); // SHIELD
        Ok::<_, String>(frame.encode()) // SHIELD
    }; // SHIELD
    let async_id = if tracked { // SHIELD
        asyncrt::enqueue_unrefed(pull) // SHIELD
    } else { // SHIELD
        asyncrt::enqueue_invocation(pull) // SHIELD
    }; // SHIELD
    rv.set(promise_for(scope, async_id));
}

pub(super) fn op_ws_connect(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    rv: v8::ReturnValue<v8::Value>,
) {
    let Some(id) = socket_made(scope, args.get(0)) else { // SHIELD
        return loader_throw(scope, NO_SOCKET); // SHIELD
    }; // SHIELD
    let owner = match socket_owner(scope, args.get(1)) { // SHIELD
        Ok(owner) => owner, // SHIELD
        Err(error) => return loader_throw(scope, &error),
    };
    let url = args.get(2).to_rust_string_lossy(scope);
    let protocols: Vec<String> = match from_js::value(scope, args.get(3)) { // SHIELD
        Ok(protocols) => protocols,
        Err(error) => {
            return loader_throw(
                scope,
                &format!("WebSocket: the subprotocols are not a list: {error}"), // SHIELD
            ) // SHIELD
        } // SHIELD
    }; // SHIELD
    dial(scope, rv, id, owner, url, protocols, Vec::new(), false); // SHIELD
}

pub(super) fn op_ws_bind_target(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let Some(id) = socket_made(scope, args.get(0)) else { // SHIELD
        return loader_throw(scope, NO_SOCKET); // SHIELD
    }; // SHIELD
    let Ok(target) = from_js::value::<WsTarget>(scope, args.get(1)) // SHIELD
    else {
        return loader_throw(scope, "WebSocket target is not valid");
    };
    let (cell, instance) = match socket_owner(scope, args.get(2)) { // SHIELD
        Ok(owner) => owner, // SHIELD
        Err(error) => return loader_throw(scope, &error),
    };
    let facet = match dialing_facet(scope, &cell) {
        Ok(facet) => facet,
        Err(error) => return loader_throw(scope, &error),
    };
    let hosted = ws_host().is_some(); // SHIELD
    if hosted && facet.is_some() { // SHIELD
        return loader_throw(
            scope,
            "the host does not carry the WebSockets of a Durable Object facet", // SHIELD
        ); // SHIELD
    } // SHIELD
    let polled = cell.is_empty(); // SHIELD
    let pull_tx = polled.then(|| { // SHIELD
        let (pull_tx, pull_rx) = ws_pull_channel();
        ws_pull_register(id, pull_rx);
        pull_tx
    });
    if cell.is_empty() {
        ws_track_request_socket(scope, id); // SHIELD
    } // SHIELD
    ws_register_outbound(id, &cell, instance, facet); // SHIELD
    if hosted { // SHIELD
        ws_bind_started(id, &cell); // SHIELD
    } // SHIELD
    let event = event_context(scope); // SHIELD
    let (tx, rx) = tokio::sync::oneshot::channel();
    let sent = outbound_ws_tx().is_some_and(|sender| {
        sender
            .send(OutboundWsReq {
                caller: event.host_request(), // SHIELD
                scope: target.scope.clone(),
                id,
                url: String::new(),
                protocols: Vec::new(),
                pull: pull_tx, // SHIELD
                headers: Vec::new(),
                want_response: false,
                target: Some(target),
                facet: None,
                reply: tx,
            })
            .is_ok()
    });
    let unanswered = BindUnanswered(id); // SHIELD
    let bind = async move { // SHIELD
        let unanswered = unanswered; // SHIELD
        if !sent {
            return Err::<String, String>("no outbound WebSocket channel".into());
        }
        let answer = match tokio::time::timeout(BIND_WAIT, rx).await { // SHIELD
            Ok(answer) => answer,
            Err(_) => {
                return Err(format!(
                    "WebSocket bind failed: the node did not answer in {} s", // SHIELD
                    BIND_WAIT.as_secs() // SHIELD
                )) // SHIELD
            } // SHIELD
        }; // SHIELD
        std::mem::forget(unanswered); // SHIELD
        ws_bind_answered(id, matches!(answer, Ok(Ok(_)))); // SHIELD
        match answer { // SHIELD
            Ok(Ok(_)) => Ok(String::new()),
            Ok(Err(error)) => Err(format!("WebSocket bind failed: {error:#}")), // SHIELD
            Err(error) => Err(format!("WebSocket connector dropped: {error}")),
        }
    };
    let async_id = if hosted { // SHIELD
        asyncrt::enqueue_io_context(bind) // SHIELD
    } else { // SHIELD
        asyncrt::enqueue(bind) // SHIELD
    }; // SHIELD
    rv.set(promise_for(scope, async_id));
}
const BIND_WAIT: std::time::Duration = std::time::Duration::from_secs(10); // SHIELD

struct BindUnanswered(u64); // SHIELD

impl Drop for BindUnanswered { // SHIELD
    fn drop(&mut self) {
        ws_bind_answered(self.0, false); // SHIELD
    } // SHIELD
}

pub(super) fn op_ws_accept(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    _rv: v8::ReturnValue<v8::Value>,
) {
    let cell = args.get(1).to_rust_string_lossy(scope);
    let named = args.get(0).integer_value(scope).unwrap_or(0).max(0) as u64; // SHIELD
    if let Err(refusal) = // SHIELD
        accepted_by_its_own(scope, &cell).and_then(|()| ws_used_by_its_own(scope, named)) // SHIELD
    { // SHIELD
        return loader_throw(scope, refusal); // SHIELD
    } // SHIELD
    let Some(id) = socket_made(scope, args.get(0)) else { // SHIELD
        return loader_throw(scope, NO_SOCKET); // SHIELD
    }; // SHIELD
    let tags: Vec<String> = match from_js::value(scope, args.get(2)) { // SHIELD
        Ok(tags) => tags,
        Err(error) => {
            return loader_throw(
                scope,
                &format!("websocket: the tag list is not a JSON array: {error}"),
            )
        }
    };
    let attachment = view_bytes(args.get(3)); // SHIELD
    if ws_host().is_some() { // SHIELD
        if tags.len() > WS_MAX_TAGS { // SHIELD
            return loader_throw(
                scope,
                &format!("a Hibernatable WebSocket cannot have more than {WS_MAX_TAGS} tags"), // SHIELD
            ); // SHIELD
        } // SHIELD
        if let Some(tag) = tags.iter().find(|tag| tag.len() > WS_MAX_TAG_BYTES) { // SHIELD
            return loader_throw(
                scope,
                &format!(
                    "\"{tag}\" is longer than the max tag length ({WS_MAX_TAG_BYTES} characters)." // SHIELD
                ), // SHIELD
            ); // SHIELD
        } // SHIELD
        if let Some(bytes) = attachment // SHIELD
            .as_ref() // SHIELD
            .filter(|bytes| bytes.len() > WS_MAX_ATTACHMENT_BYTES) // SHIELD
        { // SHIELD
            return loader_throw(scope, &attachment_too_large(bytes.len())); // SHIELD
        } // SHIELD
    } // SHIELD
    let instance = running_instance(scope).map_or(0, |own| own.id()); // SHIELD
    let replaced_regular_scope = {
        let registry = ws_registry();
        let mut registry = registry.lock().unwrap();
        let sockets = &mut registry.metadata;
        let replaced_regular_scope = sockets
            .get(&id)
            .filter(|meta| !meta.hibernatable)
            .map(|meta| meta.scope.clone());
        sockets
            .entry(id)
            .and_modify(|meta| {
                meta.scope = cell.clone();
                meta.instance = 0; // SHIELD
                meta.hibernatable = true;
                meta.tags = tags.clone();
                if attachment.is_some() { // SHIELD
                    meta.attachment = attachment.clone(); // SHIELD
                } // SHIELD
            })
            .or_insert(WsMeta {
                scope: cell.clone(),
                instance,
                hibernatable: true,
                tags,
                attachment,
                pending: Vec::new(),
                auto_response_at: None,
                facet: None,
                close_sent: false, // SHIELD
                ended: false, // SHIELD
                state_sequence: 0, // SHIELD
                note_version: 0, // SHIELD
            });
        replaced_regular_scope
    };
    if let Some(scope) = replaced_regular_scope {
        decrement_regular_ws(&scope);
    }
    ws_host_state(event_context(scope).host_request(), id); // SHIELD
    tracing::info!(ws_id = id, scope = %cell, "accepted hibernatable WebSocket");
}
pub(super) fn op_ws_accept_regular(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    _rv: v8::ReturnValue<v8::Value>,
) {
    let Some(id) = socket_made(scope, args.get(0)) else { // SHIELD
        return loader_throw(scope, NO_SOCKET); // SHIELD
    }; // SHIELD
    let (cell, instance) = match socket_owner(scope, args.get(1)) { // SHIELD
        Ok(owner) => owner, // SHIELD
        Err(error) => return loader_throw(scope, &error),
    };
    let inserted = {
        let registry = ws_registry();
        let mut registry = registry.lock().unwrap();
        let sockets = &mut registry.metadata;
        if let std::collections::hash_map::Entry::Vacant(entry) = sockets.entry(id) {
            entry.insert(WsMeta {
                scope: cell.clone(),
                instance,
                hibernatable: false,
                tags: Vec::new(),
                attachment: None,
                pending: Vec::new(),
                auto_response_at: None,
                facet: None,
                close_sent: false, // SHIELD
                ended: false, // SHIELD
                state_sequence: 0, // SHIELD
                note_version: 0, // SHIELD
            });
            true
        } else {
            false
        }
    };
    if inserted {
        increment_regular_ws(&cell);
        ws_host_state(event_context(scope).host_request(), id); // SHIELD
    }
    tracing::info!(ws_id = id, scope = %cell, "accepted regular WebSocket");
}
pub(super) fn op_ws_list(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let Some(cell) = own_cell(scope, args.get(0)) else { // SHIELD
        rv.set(v8::String::new(scope, "[]").unwrap().into()); // SHIELD
        return; // SHIELD
    }; // SHIELD
    let tag = args.get(1);
    let tag = if tag.is_undefined() || tag.is_null() {
        None
    } else {
        Some(tag.to_rust_string_lossy(scope))
    };
    let rows = ws_registry()
        .lock()
        .unwrap()
        .metadata
        .iter()
        .filter(|(_, meta)| {
            meta.hibernatable
                && !meta.ended // SHIELD
                && meta.scope == cell
                && tag.as_ref().is_none_or(|tag| meta.tags.contains(tag))
        })
        .map(|(id, meta)| {
            serde_json::json!({
                "id": id,
                "tags": meta.tags,
                "attachment": meta.attachment,
                "closeSent": meta.close_sent, // SHIELD
            })
        })
        .collect::<Vec<_>>();
    let json = serde_json::to_string(&rows).unwrap();
    v8_strings::answer(scope, rv, &json); // SHIELD
} // SHIELD
fn attachment_too_large(bytes: usize) -> String { // SHIELD
    format!(
        "A WebSocket 'attachment' cannot be larger than {WS_MAX_ATTACHMENT_BYTES} bytes.\
         'attachment' was {bytes} bytes." // SHIELD for lines 1092-1093
    ) // SHIELD
}

pub(super) fn op_ws_attachment_set(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    _rv: v8::ReturnValue<v8::Value>,
) {
    let id = match socket_used(scope, args.get(0)) { // SHIELD
        Ok(Some(id)) => id, // SHIELD
        Ok(None) => return,
        Err(refusal) => return loader_throw(scope, refusal), // SHIELD
    }; // SHIELD
    let Some(attachment) = view_bytes(args.get(1)) else {
        let message = v8::String::new(scope, "__ws_attachment_set expects bytes").unwrap();
        let exception = v8::Exception::type_error(scope, message);
        scope.throw_exception(exception);
        return;
    };
    if ws_host().is_some() && attachment.len() > WS_MAX_ATTACHMENT_BYTES { // SHIELD
        return loader_throw(scope, &attachment_too_large(attachment.len())); // SHIELD
    } // SHIELD
    let stored = match ws_registry().lock().unwrap().metadata.get_mut(&id) { // SHIELD
        Some(meta) => { // SHIELD
            meta.attachment = Some(attachment.to_vec());
            true
        }
        None => false,
    };
    if stored {
        ws_host_state(event_context(scope).host_request(), id); // SHIELD
    }
}

pub(super) fn op_ws_auto_response_set(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    _rv: v8::ReturnValue<v8::Value>,
) {
    let Some(cell) = own_cell(scope, args.get(0)) else { // SHIELD
        return;
    };
    let request = args.get(1);
    if request.is_null() || request.is_undefined() {
        ws_auto_responses().lock().unwrap().remove(&cell);
        if let Some(host) = ws_host() { // SHIELD
            host(WsHostEvent::AutoResponse { // SHIELD
                cell, // SHIELD
                request: event_context(scope).host_request(), // SHIELD
                pair: None, // SHIELD
            }); // SHIELD
        } // SHIELD
        return;
    }
    let request = request.to_rust_string_lossy(scope);
    let response = args.get(2).to_rust_string_lossy(scope);
    if let Some(host) = ws_host() { // SHIELD
        host(WsHostEvent::AutoResponse { // SHIELD
            cell: cell.clone(),
            request: event_context(scope).host_request(), // SHIELD
            pair: Some((request.clone(), response.clone())), // SHIELD
        }); // SHIELD
    } // SHIELD
    ws_auto_responses()
        .lock()
        .unwrap()
        .insert(cell, (request, response));
}
pub(super) fn op_ws_auto_response_get(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    rv: v8::ReturnValue<v8::Value>,
) {
    let pair = own_cell(scope, args.get(0)) // SHIELD
        .and_then(|cell| ws_auto_responses().lock().unwrap().get(&cell).cloned()); // SHIELD
    let json = match pair {
        Some((request, response)) => serde_json::to_string(&[request, response]).unwrap(),
        None => "null".to_string(),
    };
    v8_strings::answer(scope, rv, &json); // SHIELD
}
pub(super) fn op_ws_auto_response_ts(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let id = socket_held(scope, args.get(0)); // SHIELD
    let stamped = id.and_then(|id| { // SHIELD
        let registry = ws_registry();
        let registry = registry.lock().unwrap();
        registry.metadata.get(&id)?.auto_response_at // SHIELD
    }); // SHIELD
    match stamped {
        Some(ms) => rv.set(v8::Number::new(scope, ms).into()),
        None => rv.set(v8::null(scope).into()),
    }
}
