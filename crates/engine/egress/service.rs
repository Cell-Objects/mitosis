use bytes::Bytes;
use cellobjects::host_channels::AssetCallReq;
use cellobjects::host_channels::SvcCallReq;
use cellobjects::host_channels::SvcRpcReq;
use cellobjects::WorkerRpcOperation;
use cellobjects_engine_wire::v1;
use cellobjects_engine_wire::v1::from_engine::Msg as FromMsg;
use cellobjects_engine_wire::v1::to_engine::Msg as ToMsg;

use super::do_call::asked;
use super::do_call::failure;
use super::do_call::head;
use super::do_call::http_response;
use super::do_call::request_body;
use super::Bridge;

const NO_REQUEST: &str = "a binding call needs a running request, and this code has none";

pub async fn call(bridge: Bridge, request: SvcCallReq) {
    let SvcCallReq {
        caller,
        cancel,
        generation,
        script,
        entrypoint,
        url,
        method,
        body,
        body_guard,
        headers,
        reply,
    } = request;
    let Some(caller) = bridge.requests.get(caller) else {
        let _ = reply.send(Err(anyhow::anyhow!(NO_REQUEST)));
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
    let message = v1::FromEngine {
        cell: owner.cell.clone(),
        epoch: owner.epoch,
        req_id: owner.req_id,
        msg: Some(FromMsg::SvcCall(v1::SvcCall {
            ticket: None,
            generation,
            script,
            entrypoint: entrypoint.map(|entrypoint| v1::Entrypoint {
                name: entrypoint.name,
                props: Bytes::from(entrypoint.props.to_vec()),
            }),
            head: Some(head(method, url, headers)),
            body: body.map(|kind| v1::Body { kind: Some(kind) }),
        })),
        ..Default::default()
    };
    let mut reply = reply;
    let answer = asked(&bridge, &caller, message, cancel, reply.closed()).await;
    drop(working);
    let Some(answer) = answer else { return };
    let response = answer.and_then(|answer| match answer.msg {
        Some(ToMsg::SvcCallReply(answer)) => match (answer.error, answer.response) {
            (Some(error), _) => Err(failure(&error)),
            (None, Some(response)) => http_response(&bridge, &caller, response),
            (None, None) => Err(anyhow::anyhow!("the node answered a call without a response")),
        },
        _ => Err(anyhow::anyhow!("the node answered a service call with another message")),
    });
    let _ = reply.send(response);
}

pub async fn rpc(bridge: Bridge, request: SvcRpcReq) {
    let SvcRpcReq {
        caller,
        generation,
        script,
        entrypoint,
        props,
        operation,
        reply,
    } = request;
    let Some(caller) = bridge.requests.get(caller) else {
        let _ = reply.send(Err(anyhow::anyhow!(NO_REQUEST)));
        return;
    };
    let owner = caller.owner.clone();
    let working = caller.lane.as_ref().map(|lane| lane.work.enter());
    let (path, kind) = match operation {
        WorkerRpcOperation::Get { path } => (path, v1::rpc_operation::Kind::Get(true)),
        WorkerRpcOperation::Call { path, args } => {
            (path, v1::rpc_operation::Kind::CallArgs(Bytes::from(args)))
        }
    };
    let message = v1::FromEngine {
        cell: owner.cell.clone(),
        epoch: owner.epoch,
        req_id: owner.req_id,
        msg: Some(FromMsg::SvcRpc(v1::SvcRpc {
            ticket: None,
            generation,
            script,
            entrypoint: Some(v1::Entrypoint {
                name: entrypoint,
                props: Bytes::from(props),
            }),
            operation: Some(v1::RpcOperation {
                path,
                kind: Some(kind),
            }),
        })),
        ..Default::default()
    };
    let mut reply = reply;
    let answer = asked(&bridge, &caller, message, None, reply.closed()).await;
    drop(working);
    let Some(answer) = answer else { return };
    let result = answer.and_then(|answer| match answer.msg {
        Some(ToMsg::SvcRpcReply(answer)) => match answer.error {
            Some(error) => Err(failure(&error)),
            None => Ok(answer.result.to_vec()),
        },
        _ => Err(anyhow::anyhow!("the node answered a service RPC with another message")),
    });
    let _ = reply.send(result);
}

pub async fn asset(bridge: Bridge, request: AssetCallReq) {
    let AssetCallReq {
        caller,
        generation,
        script,
        url,
        method,
        headers,
        reply,
    } = request;
    let Some(caller) = bridge.requests.get(caller) else {
        let _ = reply.send(Err(anyhow::anyhow!(NO_REQUEST)));
        return;
    };
    let owner = caller.owner.clone();
    let working = caller.lane.as_ref().map(|lane| lane.work.enter());
    let message = v1::FromEngine {
        cell: owner.cell.clone(),
        epoch: owner.epoch,
        req_id: owner.req_id,
        msg: Some(FromMsg::AssetCall(v1::AssetCall {
            generation,
            script,
            head: Some(head(method, url, headers)),
        })),
        ..Default::default()
    };
    let mut reply = reply;
    let answer = asked(&bridge, &caller, message, None, reply.closed()).await;
    drop(working);
    let Some(answer) = answer else { return };
    let response = answer.and_then(|answer| match answer.msg {
        Some(ToMsg::AssetCallReply(answer)) => match (answer.error, answer.response) {
            (Some(error), _) => Err(failure(&error)),
            (None, Some(response)) => http_response(&bridge, &caller, response),
            (None, None) => Err(anyhow::anyhow!("the node answered an asset without a response")),
        },
        _ => Err(anyhow::anyhow!("the node answered an asset call with another message")),
    });
    let _ = reply.send(response);
}
