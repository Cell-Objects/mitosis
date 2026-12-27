use bytes::Bytes;
use cellobjects::host_channels::AssetCallReq;
use cellobjects::host_channels::ServiceTarget;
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

fn wire_target(target: ServiceTarget) -> Option<v1::ServiceTarget> {
    use v1::service_target::Target;
    let target = match target {
        ServiceTarget::Binding(name) => Target::Binding(name),
        ServiceTarget::OwnExport { name, props } => Target::OwnExport(v1::Entrypoint {
            name,
            props: Bytes::from(props),
            props_json: String::new(),
        }),
    };
    Some(v1::ServiceTarget {
        target: Some(target),
    })
}

pub async fn call(bridge: Bridge, request: SvcCallReq) {
    let SvcCallReq {
        caller,
        cancel,
        generation,
        target,
        url,
        method,
        body,
        body_guard,
        headers,
        cf,
        reply,
    } = request;
    let Some(caller) = bridge.requests.get(caller) else {
        let _ = reply.send(Err(anyhow::anyhow!(NO_REQUEST)));
        return;
    };
    let owner = caller.owner.clone();
    let working = caller.lane.as_ref().map(|lane| lane.work.enter());
    let (body, upload) = match request_body(body, body_guard, false, None) {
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
            head: Some(head(method, url, headers)),
            body,
            target: wire_target(target),
            cf_json: cf,
        })),
        ..Default::default()
    };
    let mut reply = reply;
    let answer = asked(&bridge, &caller, message, upload, cancel, reply.closed()).await;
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
        target,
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
            operation: Some(v1::RpcOperation {
                path,
                kind: Some(kind),
            }),
            target: wire_target(target),
        })),
        ..Default::default()
    };
    let mut reply = reply;
    let answer = asked(&bridge, &caller, message, None, None, reply.closed()).await;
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
            head: Some(head(method, url, headers)),
        })),
        ..Default::default()
    };
    let mut reply = reply;
    let answer = asked(&bridge, &caller, message, None, None, reply.closed()).await;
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
