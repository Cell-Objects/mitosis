use bytes::Bytes;
use cellobjects::ws_registry::DeclinedUpgrade;
use cellobjects::ws_registry::OutboundWsOpen;
use cellobjects::ws_registry::OutboundWsReq;
use cellobjects_engine_wire::v1;
use cellobjects_engine_wire::v1::from_engine::Msg as FromMsg;
use cellobjects_engine_wire::v1::to_engine::Msg as ToMsg;

use super::do_call::failure;
use super::do_call::http_response;
use super::do_call::settled;
use super::fetch::EGRESS_REFUSAL_MARKER;
use super::Bridge;

pub async fn connect(bridge: Bridge, request: OutboundWsReq) {
    let OutboundWsReq {
        caller,
        id,
        url,
        protocols,
        pull,
        headers,
        want_response,
        target,
        reply,
        ..
    } = request;
    if let Some(target) = target {
        return bind(bridge, caller, id, pull, target, reply).await;
    }
    let Some(caller) = bridge.requests.get(caller) else {
        let _ = reply.send(Err(anyhow::anyhow!(
            "new WebSocket() needs a running request, and this code has none"
        )));
        return;
    };
    if pull.is_some() && caller.lane.is_some() {
        let _ = reply.send(Err(anyhow::anyhow!(
            "new WebSocket() is not supported yet in a Worker that a Durable Object loaded"
        )));
        return;
    }
    let owner = caller.owner.clone();
    let mut polled = pull.map(|pull| {
        bridge.sockets.caller_end(id, pull, owner.req_id, 0);
        Unopened {
            sockets: bridge.sockets.clone(),
            id,
            opened: false,
        }
    });
    let working = caller.lane.as_ref().map(|lane| lane.work.enter());
    let message = v1::FromEngine {
        cell: owner.cell.clone(),
        epoch: owner.epoch,
        req_id: owner.req_id,
        msg: Some(FromMsg::WsConnect(v1::WsConnect {
            ws_id: id,
            url,
            protocols,
            headers: headers
                .into_iter()
                .map(|(name, value)| v1::Header {
                    name,
                    value: Bytes::from(value.into_bytes()),
                })
                .collect(),
            want_response,
            target: None,
        })),
        ..Default::default()
    };
    let mut reply = reply;
    let started = bridge
        .calls
        .start(
            &bridge.conn,
            caller.lane.clone(),
            message,
            caller.gone(reply.closed()),
        )
        .await;
    let Some(mut call) = started else {
        let _ = reply.send(Err(anyhow::anyhow!(
            "new WebSocket(): the request is ending"
        )));
        return;
    };
    let answer = settled(&mut call, &caller, None, caller.gone(reply.closed())).await;
    drop(working);
    let Some(answer) = answer else { return };
    let answer = match answer {
        Ok(v1::ToEngine {
            msg: Some(ToMsg::WsConnectReply(answer)),
            ..
        }) => answer,
        Ok(_) => {
            let _ = reply.send(Err(anyhow::anyhow!(
                "the node answered a WebSocket's dial with another message"
            )));
            return;
        }
        Err(error) => {
            let _ = reply.send(Err(error));
            return;
        }
    };
    let opened = match answer.error {
        Some(error) if error.kind() == v1::ErrorKind::EgressDenied => {
            Err(anyhow::anyhow!(
                "{EGRESS_REFUSAL_MARKER}{}",
                failure(&error)
            ))
        }
        Some(error) => Err(failure(&error)),
        None => match answer.response {
            Some(head) if want_response && head.status != 101 => http_response(
                &bridge,
                &caller,
                v1::HttpResponse {
                    head: Some(head),
                    body: answer.body,
                    websocket: None,
                },
            )
            .map(|response| OutboundWsOpen {
                protocol: None,
                declined: Some(DeclinedUpgrade { response }),
            }),
            _ => {
                if let Some(polled) = polled.as_mut() {
                    polled.opened = true;
                }
                Ok(OutboundWsOpen {
                    protocol: Some(answer.protocol),
                    declined: None,
                })
            }
        },
    };
    let _ = reply.send(opened);
}

struct Unopened {
    sockets: std::sync::Arc<crate::websockets::Sockets>,
    id: u64,
    opened: bool,
}

impl Drop for Unopened {
    fn drop(&mut self) {
        if !self.opened {
            self.sockets.caller_end_refused(self.id);
        }
    }
}

async fn bind(
    bridge: Bridge,
    caller: Option<cellobjects::js::RequestId>,
    id: u64,
    pull: Option<cellobjects::ws_registry::WsPullSender>,
    target: cellobjects::engine_api::WsTarget,
    mut reply: tokio::sync::oneshot::Sender<anyhow::Result<OutboundWsOpen>>,
) {
    let Some(caller) = bridge.requests.get(caller) else {
        let _ = reply.send(Err(anyhow::anyhow!(
            "accept() needs the request that got the WebSocket to be running"
        )));
        return;
    };
    let owner = caller.owner.clone();
    if let Some(pull) = pull {
        bridge.sockets.caller_end(id, pull, owner.req_id, 0);
    }
    let refused = |reply: tokio::sync::oneshot::Sender<anyhow::Result<OutboundWsOpen>>,
                   error: anyhow::Error| {
        bridge.sockets.caller_end_refused(id);
        let _ = reply.send(Err(error));
    };
    let working = caller.lane.as_ref().map(|lane| lane.work.enter());
    let message = v1::FromEngine {
        cell: owner.cell.clone(),
        epoch: owner.epoch,
        req_id: owner.req_id,
        msg: Some(FromMsg::WsConnect(v1::WsConnect {
            ws_id: id,
            target: Some(v1::WsTarget {
                id: target.id,
                scope: target.scope,
                tunnel: target.tunnel,
                hibernatable: false,
            }),
            ..Default::default()
        })),
        ..Default::default()
    };
    let started = bridge
        .calls
        .start(
            &bridge.conn,
            caller.lane.clone(),
            message,
            caller.gone(reply.closed()),
        )
        .await;
    let Some(mut call) = started else {
        drop(working);
        return refused(reply, anyhow::anyhow!("accept(): the request is ending"));
    };
    let answer = settled(&mut call, &caller, None, caller.gone(reply.closed())).await;
    drop(working);
    match answer {
        None => refused(
            reply,
            anyhow::anyhow!("the request that accepted the WebSocket ended"),
        ),
        Some(Err(error)) => refused(reply, error),
        Some(Ok(v1::ToEngine {
            msg: Some(ToMsg::WsConnectReply(answer)),
            ..
        })) => match answer.error {
            Some(error) => refused(reply, failure(&error)),
            None => {
                let _ = reply.send(Ok(OutboundWsOpen {
                    protocol: Some(answer.protocol).filter(|protocol| !protocol.is_empty()),
                    declined: None,
                }));
            }
        },
        Some(Ok(_)) => refused(
            reply,
            anyhow::anyhow!("the node answered a WebSocket's bind with another message"),
        ),
    }
}
