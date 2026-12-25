use std::future::Future;

use bytes::Bytes;
use cellobjects::host_channels::RpcCallReq;
use cellobjects::host_channels::Withdrawal;
use cellobjects::js::DoCallReq;
use cellobjects::js::HttpResponse;
use cellobjects::js::RequestBody;
use cellobjects::js::RpcData;
use cellobjects_engine_wire::conn::Error;
use cellobjects_engine_wire::conn::Owner;
use cellobjects_engine_wire::v1;
use cellobjects_engine_wire::v1::from_engine::Msg as FromMsg;
use cellobjects_engine_wire::v1::to_engine::Msg as ToMsg;

use super::calls::Call;
use super::calls::NotSent;
use super::Bridge;
use crate::bodies;
use crate::cells::Caller;

const INLINE_BODY: usize = 64 * 1024;

fn gone() -> anyhow::Error {
    anyhow::anyhow!("the calling Durable Object is stopping")
}

fn unsent(not_sent: NotSent) -> anyhow::Error {
    match not_sent {
        NotSent::Gone => gone(),
        NotSent::Refused(Error::TooLarge) => {
            anyhow::anyhow!("the call is too large to send: its message is over 16 MiB")
        }
        NotSent::Refused(error) => anyhow::anyhow!("the call could not be sent: {error}"),
    }
}

pub(super) async fn asked(
    bridge: &Bridge,
    caller: &Caller,
    message: v1::FromEngine,
    cancel: Option<tokio::sync::oneshot::Receiver<Withdrawal>>,
    closed: impl Future<Output = ()>,
) -> Option<Result<v1::ToEngine, anyhow::Error>> {
    let mut gone = std::pin::pin!(caller.gone(closed));
    let mut call = match bridge
        .calls
        .try_start(&bridge.conn, caller.lane.clone(), message, gone.as_mut())
        .await
    {
        Ok(call) => call,
        Err(not_sent) => return Some(Err(unsent(not_sent))),
    };
    settled(&mut call, caller, cancel, gone).await
}

async fn answered(
    bridge: &Bridge,
    caller: &Caller,
    message: v1::FromEngine,
    cancel: &mut Option<tokio::sync::oneshot::Receiver<Withdrawal>>,
    closed: impl Future<Output = ()>,
) -> Option<(Result<v1::DoCallReply, anyhow::Error>, bool)> {
    let mut gone = std::pin::pin!(caller.gone(closed));
    let mut call = match bridge
        .calls
        .try_start(&bridge.conn, caller.lane.clone(), message, gone.as_mut())
        .await
    {
        Ok(call) => call,
        Err(not_sent) => return Some((Err(unsent(not_sent)), false)),
    };
    let answer = settled_keeping(&mut call, caller, cancel, gone).await?;
    let reply = answer.and_then(|answer| match answer.msg {
        Some(ToMsg::DoCallReply(reply)) => Ok(reply),
        _ => Err(anyhow::anyhow!("the node answered a call with another message")),
    });
    Some((reply, call.withdrawn()))
}

pub(super) fn failure(error: &v1::Error) -> anyhow::Error {
    match error.message.as_str() {
        "" => anyhow::anyhow!("the call failed ({})", error.kind().as_str_name()),
        message => anyhow::anyhow!("{message}"),
    }
}

pub(super) async fn settled(
    call: &mut Call,
    caller: &Caller,
    mut cancel: Option<tokio::sync::oneshot::Receiver<Withdrawal>>,
    ended: impl Future<Output = ()>,
) -> Option<Result<v1::ToEngine, anyhow::Error>> {
    settled_keeping(call, caller, &mut cancel, ended).await
}

async fn settled_keeping(
    call: &mut Call,
    caller: &Caller,
    cancel: &mut Option<tokio::sync::oneshot::Receiver<Withdrawal>>,
    ended: impl Future<Output = ()>,
) -> Option<Result<v1::ToEngine, anyhow::Error>> {
    let leaving = async {
        match &caller.lane {
            Some(lane) => lane.leaving().await,
            None => std::future::pending().await,
        }
    };
    tokio::pin!(leaving);
    let mut ended = std::pin::pin!(ended);
    let mut told = false;
    loop {
        let aborted = async {
            match cancel.as_mut() {
                Some(cancel) => cancel.await.ok(),
                None => std::future::pending().await,
            }
        };
        tokio::select! {
            biased;
            answer = call.answer() => return answer.ok().map(Ok),
            _ = &mut leaving => {
                return Some(Err(gone()))
            }
            fired = aborted => {
                *cancel = None;
                match fired {
                    Some(Withdrawal::Aborted) => call.cancel(Withdrawal::Aborted).await,
                    Some(Withdrawal::CallerGone) if caller.lane.is_none() => {
                        call.cancel(Withdrawal::CallerGone).await;
                    }
                    Some(Withdrawal::CallerGone) | None => {}
                }
            }
            _ = &mut ended, if !told => {
                told = true;
                call.cancel(Withdrawal::CallerGone).await;
            }
        }
    }
}

pub(super) fn request_body(
    bridge: &Bridge,
    owner: &Owner,
    body: RequestBody,
    guard: cellobjects::js::RequestBodyGuard,
    keep_empty: bool,
) -> Result<Option<v1::body::Kind>, String> {
    sized_request_body(bridge, owner, body, guard, keep_empty, None)
}

pub(super) fn sized_request_body(
    bridge: &Bridge,
    owner: &Owner,
    body: RequestBody,
    mut guard: cellobjects::js::RequestBodyGuard,
    keep_empty: bool,
    length: Option<u64>,
) -> Result<Option<v1::body::Kind>, String> {
    let chunks = match body {
        RequestBody::Bytes(bytes) if bytes.is_empty() && !keep_empty => return Ok(None),
        RequestBody::Bytes(bytes) if bytes.len() <= INLINE_BODY => {
            return Ok(Some(v1::body::Kind::Inline(bytes)))
        }
        RequestBody::Bytes(bytes) => {
            let whole: cellobjects::js::HttpChunkStream =
                Box::pin(futures_util::stream::once(async move { Ok(bytes.to_vec()) }));
            whole
        }
        RequestBody::Stream(id) => cellobjects::http_streams::take_body_stream(id)?,
    };
    let handle = bodies::outgoing_sized(&bridge.conn, owner.clone(), &bridge.runtime, chunks, length)
        .map_err(|failure| failure.to_string())?;
    guard.disarm();
    Ok(Some(v1::body::Kind::Stream(handle)))
}

pub async fn fetch(bridge: Bridge, request: DoCallReq) {
    let DoCallReq {
        caller,
        request_id: _,
        cancel,
        deliver_abort_to_handler,
        scope,
        name,
        url,
        method,
        body,
        body_guard,
        headers,
        reply,
        order,
    } = request;
    let Some(caller) = bridge.requests.get(caller) else {
        let _ = reply.send(Err(anyhow::anyhow!(
            "a Durable Object call needs a running request, and this code has none"
        )));
        return;
    };
    let owner = caller.owner.clone();
    let working = caller.lane.as_ref().map(|lane| lane.work.enter());
    let body = match request_body(&bridge, &owner, body, body_guard, false) {
        Ok(body) => body,
        Err(failure) => {
            let _ = reply.send(Err(anyhow::anyhow!("the request body: {failure}")));
            return;
        }
    };
    let place = order.map(|place| {
        let named = v1::CallOrder {
            caller_req_id: owner.req_id,
            caller_cell: owner.cell.clone(),
            seq: place.seq(),
        };
        bridge.orders.keep(&named, &scope, place);
        named
    });
    let message = v1::FromEngine {
        cell: owner.cell.clone(),
        epoch: owner.epoch,
        req_id: owner.req_id,
        msg: Some(FromMsg::DoCall(v1::DoCall {
            ticket: None,
            scope: scope.clone(),
            name,
            call: Some(v1::do_call::Call::Fetch(v1::DoFetch {
                head: Some(v1::HttpRequestHead {
                    method,
                    url,
                    headers: headers
                        .into_iter()
                        .map(|(name, value)| v1::Header {
                            name,
                            value: Bytes::from(value.into_bytes()),
                        })
                        .collect(),
                }),
                body: body.map(|kind| v1::Body { kind: Some(kind) }),
            })),
            deliver_abort_to_handler,
            order: place.clone(),
            parent: None,
        })),
        ..Default::default()
    };
    let (mut cancel, mut reply) = (cancel, reply);
    let answer = answered(&bridge, &caller, message, &mut cancel, reply.closed()).await;
    if let Some(place) = &place {
        drop(bridge.orders.take(place, &scope));
    }
    drop(working);
    let Some((answer, withdrawn)) = answer else { return };
    let response = answer.and_then(|answer| match (answer.error, answer.result) {
        (Some(error), _) => Err(failure(&error)),
        (None, Some(v1::do_call_reply::Result::Response(response))) if withdrawn => {
            if let Some(v1::body::Kind::Stream(handle)) =
                response.body.as_ref().and_then(|body| body.kind.as_ref())
            {
                bridge
                    .conn
                    .refuse(*handle, &owner, v1::StreamCode::Cancelled);
            }
            Err(anyhow::anyhow!("the call was aborted"))
        }
        (None, Some(v1::do_call_reply::Result::Response(response))) => {
            abortable_http_response(&bridge, &caller, response, cancel)
        }
        (None, _) => Err(anyhow::anyhow!("the node answered a fetch without a response")),
    });
    if let Err(Ok(unread)) = reply.send(response) {
        drop(unread);
    }
}

pub(super) fn http_response(
    bridge: &Bridge,
    caller: &Caller,
    response: v1::HttpResponse,
) -> anyhow::Result<HttpResponse> {
    abortable_http_response(bridge, caller, response, None)
}

fn abortable_http_response(
    bridge: &Bridge,
    caller: &Caller,
    response: v1::HttpResponse,
    aborted: Option<tokio::sync::oneshot::Receiver<Withdrawal>>,
) -> anyhow::Result<HttpResponse> {
    let owner = &caller.owner;
    let websocket = match response.websocket.and_then(|upgrade| upgrade.kind) {
        None => None,
        Some(v1::ws_upgrade::Kind::Cell(target)) => {
            caller.sockets.give(target.id, &target.scope);
            Some(cellobjects::js::HttpResponseWebSocket::Cell(
                cellobjects::js::WsTarget {
                    id: target.id,
                    scope: target.scope,
                    tunnel: target.tunnel,
                },
            ))
        }
        Some(v1::ws_upgrade::Kind::WorkerWsId(_)) => {
            crate::serve::refuse_body(&bridge.conn, owner, response.body.as_ref());
            anyhow::bail!("this engine cannot take over a stateless Worker's WebSocket yet");
        }
    };
    let head = response.head.unwrap_or_default();
    let (body, stream) = match response.body.and_then(|body| body.kind) {
        None => (Vec::new(), None),
        Some(v1::body::Kind::Inline(bytes)) => (bytes.to_vec(), None),
        Some(v1::body::Kind::Stream(handle)) => {
            let stream = bridge
                .conn
                .claim(handle, owner)
                .ok_or_else(|| anyhow::anyhow!("the response body is not an open stream"))?;
            let body = match aborted {
                Some(aborted) => bodies::abortable_response(stream, aborted),
                None => bodies::response(stream),
            };
            (Vec::new(), Some(body))
        }
    };
    Ok(HttpResponse {
        status: u16::try_from(head.status).unwrap_or(502),
        body,
        stream,
        headers: crate::serve::header_pairs(head.headers),
        websocket,
        write_position: None,
        observed_position: None,
    })
}

pub async fn rpc(bridge: Bridge, request: RpcCallReq) {
    let RpcCallReq {
        caller,
        scope,
        name,
        method,
        args,
        reply,
    } = request;
    let Some(caller) = bridge.requests.get(caller) else {
        let _ = reply.send(Err(anyhow::anyhow!(
            "a Durable Object call needs a running request, and this code has none"
        )));
        return;
    };
    let owner = caller.owner.clone();
    let working = caller.lane.as_ref().map(|lane| lane.work.enter());
    let json = matches!(args, RpcData::Json(_));
    let args = match args {
        RpcData::Json(json) => bodies::RpcValue::Inline(v1::rpc_data::Kind::Json(json)),
        RpcData::V8(bytes) => match bodies::RpcValue::v8(&bridge.conn, owner.clone(), bytes) {
            Ok(value) => value,
            Err(failure) => {
                let _ = reply.send(Err(anyhow::anyhow!("the RPC arguments: {failure}")));
                return;
            }
        },
    };
    let message = v1::FromEngine {
        cell: owner.cell.clone(),
        epoch: owner.epoch,
        req_id: owner.req_id,
        msg: Some(FromMsg::DoCall(v1::DoCall {
            ticket: None,
            scope,
            name,
            call: Some(v1::do_call::Call::Rpc(v1::DoRpc {
                method,
                args: Some(v1::RpcData {
                    kind: Some(args.kind()),
                }),
            })),
            deliver_abort_to_handler: false,
            order: None,
            parent: None,
        })),
        ..Default::default()
    };
    let mut reply = reply;
    let started = bridge
        .calls
        .try_start(
            &bridge.conn,
            caller.lane.clone(),
            message,
            caller.gone(reply.closed()),
        )
        .await;
    let mut call = match started {
        Ok(call) => call,
        Err(not_sent) => {
            drop(args);
            drop(working);
            let _ = reply.send(Err(unsent(not_sent)));
            return;
        }
    };
    let (answered, unwanted) = tokio::sync::oneshot::channel::<()>();
    args.send(&bridge.runtime, async move {
        let _ = unwanted.await;
    });
    let answer = settled(&mut call, &caller, None, caller.gone(reply.closed())).await;
    drop(answered);
    let Some(answer) = answer else {
        drop(working);
        return;
    };
    let answer = answer.and_then(|answer| match answer.msg {
        Some(ToMsg::DoCallReply(reply)) => Ok(reply),
        _ => Err(anyhow::anyhow!(
            "the node answered a call with another message"
        )),
    });
    let data = match answer {
        Err(failure) => Err(failure),
        Ok(answer) => rpc_result(&bridge, &caller, json, answer).await,
    };
    drop(working);
    let _ = reply.send(data);
}

async fn rpc_result(
    bridge: &Bridge,
    caller: &Caller,
    json: bool,
    answer: v1::DoCallReply,
) -> anyhow::Result<RpcData> {
    let kind = match answer.result {
        Some(v1::do_call_reply::Result::Data(data)) => data.kind,
        _ => None,
    };
    let stream = match &kind {
        Some(v1::rpc_data::Kind::V8Stream(handle)) => bridge.conn.claim(*handle, &caller.owner),
        _ => None,
    };
    if let Some(error) = answer.error {
        return Err(failure(&error));
    }
    match kind {
        Some(v1::rpc_data::Kind::V8(bytes)) if !json => Ok(RpcData::V8(bytes)),
        Some(v1::rpc_data::Kind::Json(text)) if json => Ok(RpcData::Json(text)),
        Some(v1::rpc_data::Kind::V8Stream(_)) if !json => {
            let Some(stream) = stream else {
                anyhow::bail!("the RPC result is not an open stream");
            };
            let leaving = async {
                match &caller.lane {
                    Some(lane) => lane.leaving().await,
                    None => std::future::pending().await,
                }
            };
            tokio::select! {
                biased;
                read = bodies::read_rpc_value(stream) => read
                    .map(RpcData::V8)
                    .map_err(|failure| anyhow::anyhow!("the RPC result: {failure}")),
                () = leaving => Err(gone()),
            }
        }
        None => Err(anyhow::anyhow!("the node answered an RPC without data")),
        Some(_) => Err(anyhow::anyhow!(
            "the node answered an RPC in another encoding"
        )),
    }
}

pub(super) fn head(method: String, url: String, headers: Vec<(String, String)>) -> v1::HttpRequestHead {
    v1::HttpRequestHead {
        method,
        url,
        headers: headers
            .into_iter()
            .map(|(name, value)| v1::Header {
                name,
                value: Bytes::from(value.into_bytes()),
            })
            .collect(),
    }
}
