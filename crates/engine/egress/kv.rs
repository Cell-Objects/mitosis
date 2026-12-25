use bytes::Bytes;
use cellobjects::host_channels::KvBlobAnswer;
use cellobjects::host_channels::KvBlobReq;
use cellobjects::js::RequestBody;
use cellobjects::js::RequestBodyGuard;
use cellobjects_engine_wire::v1;
use cellobjects_engine_wire::v1::from_engine::Msg as FromMsg;
use cellobjects_engine_wire::v1::to_engine::Msg as ToMsg;

use super::do_call::asked;
use super::do_call::request_body;
use super::Bridge;

const MAX_VALUE: usize = 25 * 1024 * 1024;

pub async fn blob(bridge: Bridge, request: KvBlobReq) {
    let KvBlobReq {
        caller,
        cell,
        epoch,
        request,
        mode,
        value,
        mut reply,
    } = request;
    let answer = run(&bridge, caller, &cell, epoch, &mode, request, value, reply.closed()).await;
    if let Some(answer) = answer {
        let _ = reply.send(answer);
    }
}

async fn run(
    bridge: &Bridge,
    caller: Option<cellobjects::js::RequestId>,
    cell: &str,
    epoch: u64,
    mode: &str,
    request: String,
    value: Option<Vec<u8>>,
    closed: impl std::future::Future<Output = ()>,
) -> Option<Result<KvBlobAnswer, String>> {
    let Some(caller) = bridge
        .requests
        .get(caller)
        .filter(|caller| caller.owner.cell == cell && caller.owner.epoch == epoch)
    else {
        return Some(Err(
            "KV blob I/O needs a running request of its namespace cell".to_string()
        ));
    };
    let owner = caller.owner.clone();
    let mode = mode_of(&mode);
    let value = match value {
        None => None,
        Some(bytes) => {
            let body = RequestBody::Bytes(Bytes::from(bytes));
            match request_body(bridge, &owner, body, RequestBodyGuard::of(&RequestBody::Bytes(Bytes::new())), true) {
                Ok(kind) => Some(v1::Body { kind }),
                Err(failure) => return Some(Err(format!("the value: {failure}"))),
            }
        }
    };
    let working = caller.lane.as_ref().map(|lane| lane.work.enter());
    let message = v1::FromEngine {
        cell: owner.cell.clone(),
        epoch: owner.epoch,
        req_id: owner.req_id,
        msg: Some(FromMsg::KvBlob(v1::KvBlob {
            mode: mode as i32,
            request_json: Bytes::from(request.into_bytes()),
            value,
        })),
        ..Default::default()
    };
    let answer = asked(bridge, &caller, message, None, closed).await;
    drop(working);
    let answer = match answer? {
        Ok(answer) => answer,
        Err(failure) => return Some(Err(format!("{failure:#}"))),
    };
    let Some(ToMsg::KvBlobReply(answer)) = answer.msg else {
        return Some(Err("the node answered a KV blob with another message".to_string()));
    };
    if let Some(error) = answer.error {
        return Some(Err(error.message));
    }
    Some(match answer.result {
        Some(v1::kv_blob_reply::Result::Json(json)) => String::from_utf8(json.to_vec())
            .map(KvBlobAnswer::Json)
            .map_err(|_| "the node's answer is not UTF-8".to_string()),
        Some(v1::kv_blob_reply::Result::Bytes(body)) => match body.kind {
            None => Ok(KvBlobAnswer::Bytes(Vec::new())),
            Some(v1::body::Kind::Inline(bytes)) => Ok(KvBlobAnswer::Bytes(bytes.to_vec())),
            Some(v1::body::Kind::Stream(handle)) => {
                let Some(mut stream) = bridge.conn.claim(handle, &owner) else {
                    return Some(Err("the value is not an open stream".to_string()));
                };
                let mut bytes = Vec::new();
                loop {
                    match stream.next().await {
                        Ok(Some(chunk)) if bytes.len() + chunk.data.len() <= MAX_VALUE => {
                            bytes.extend_from_slice(&chunk.data)
                        }
                        Ok(Some(_)) => break Err("the value is longer than a KV value".to_string()),
                        Ok(None) => break Ok(KvBlobAnswer::Bytes(bytes)),
                        Err(failure) => break Err(format!("the value did not arrive: {failure}")),
                    }
                }
            }
        },
        None => Err("the node answered a KV blob without a result".to_string()),
    })
}

fn mode_of(mode: &str) -> v1::KvBlobMode {
    match mode {
        "prepare" => v1::KvBlobMode::Prepare,
        "get" => v1::KvBlobMode::Get,
        "put" => v1::KvBlobMode::Put,
        "sweep" => v1::KvBlobMode::Sweep,
        _ => v1::KvBlobMode::Unspecified,
    }
}
