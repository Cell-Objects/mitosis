use bytes::Bytes;
use cellobjects::host_channels::FetchReq;
use cellobjects::js::RequestBody;
use cellobjects_engine_wire::v1;
use cellobjects_engine_wire::v1::from_engine::Msg as FromMsg;
use cellobjects_engine_wire::v1::to_engine::Msg as ToMsg;

use super::do_call::failure;
use super::do_call::http_response;
use super::do_call::settled;
use super::do_call::sized_request_body;
use super::Bridge;

pub const EGRESS_REFUSAL_MARKER: &str = "CELLOBJECTS_EGRESS_REFUSED:";

pub async fn fetch(bridge: Bridge, request: FetchReq) {
    let FetchReq {
        caller,
        cancel,
        url,
        method,
        headers,
        body,
        body_length,
        body_guard,
        redirect,
        redirects_left,
        subrequest_limit,
        redirected,
        reply,
    } = request;
    let Some(caller) = bridge.requests.get(caller) else {
        let _ = reply.send(Err(anyhow::anyhow!(
            "fetch() needs a running request, and this code has none"
        )));
        return;
    };
    let owner = caller.owner.clone();
    let working = caller.lane.as_ref().map(|lane| lane.work.enter());
    let body = match body {
        None => None,
        Some(body) => {
            let length = match &body {
                RequestBody::Bytes(bytes) => Some(bytes.len() as u64),
                RequestBody::Stream(_) => body_length,
            };
            match sized_request_body(&bridge, &owner, body, body_guard, true, length) {
                Ok(kind) => Some(v1::Body { kind }),
                Err(failure) => {
                    let _ = reply.send(Err(anyhow::anyhow!("fetch: the request body: {failure}")));
                    return;
                }
            }
        }
    };
    let redirect = match redirect.as_str() {
        "manual" => v1::RedirectMode::Manual,
        "error" => v1::RedirectMode::Error,
        _ => v1::RedirectMode::Follow,
    };
    let message = v1::FromEngine {
        cell: owner.cell.clone(),
        epoch: owner.epoch,
        req_id: owner.req_id,
        msg: Some(FromMsg::Fetch(v1::Fetch {
            ticket: None,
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
            body,
            redirect: redirect as i32,
            redirects_left: redirects_left.filter(|_| redirect == v1::RedirectMode::Follow),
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
        let _ = reply.send(Err(anyhow::anyhow!("fetch: the Durable Object is stopping")));
        return;
    };
    let answer = settled(&mut call, &caller, cancel, caller.gone(reply.closed())).await;
    drop(working);
    let Some(answer) = answer else { return };
    let response = answer.and_then(|answer| match answer.msg {
        Some(ToMsg::FetchReply(answer)) => {
            redirected(answer.redirects);
            match (answer.error, answer.response) {
            (Some(error), _) if error.kind() == v1::ErrorKind::SubrequestLimit => {
                Err(match subrequest_limit {
                    Some(limit) => anyhow::anyhow!("Worker exceeded subrequest limit of {limit}"),
                    None => failure(&error),
                })
            }
            (Some(error), _) if error.kind() == v1::ErrorKind::EgressDenied => {
                Err(anyhow::anyhow!("{EGRESS_REFUSAL_MARKER}{}", failure(&error)))
            }
            (Some(error), _) => Err(failure(&error)),
            (None, Some(response)) => http_response(&bridge, &caller, response),
            (None, None) => Err(anyhow::anyhow!("the node answered a fetch without a response")),
            }
        }
        _ => Err(anyhow::anyhow!("the node answered a fetch with another message")),
    });
    let _ = reply.send(response);
}
