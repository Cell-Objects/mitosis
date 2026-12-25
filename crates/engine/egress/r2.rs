use bytes::Bytes;
use cellobjects::host_channels::OpenedR2Bucket;
use cellobjects::host_channels::R2Answer;
use cellobjects::host_channels::R2Body;
use cellobjects::host_channels::R2Call;
use cellobjects::host_channels::R2Req;
use cellobjects::host_channels::Withdrawal;
use cellobjects::js::HttpChunkStream;
use cellobjects::js::RequestBody;
use cellobjects::js::RequestBodyGuard;
use cellobjects_engine_wire::conn::Owner;
use cellobjects_engine_wire::conn::RecvStream;
use cellobjects_engine_wire::conn::StreamError;
use cellobjects_engine_wire::v1;
use cellobjects_engine_wire::v1::from_engine::Msg as FromMsg;
use cellobjects_engine_wire::v1::r2_op::Op;
use cellobjects_engine_wire::v1::to_engine::Msg as ToMsg;
use cellobjects_engine_wire::v1::StreamCode;

use super::do_call::request_body;
use super::Bridge;
use crate::bodies;

pub async fn op(bridge: Bridge, request: R2Req) {
    let R2Req {
        caller,
        bucket,
        call,
        mut reply,
    } = request;
    let Some(caller) = bridge.requests.get(caller) else {
        let _ = reply.send(Err(
            "an R2 call needs a running request, and this code has none".to_string(),
        ));
        return;
    };
    let owner = caller.owner.clone();
    let (bucket, remote) = match OpenedR2Bucket::from_name(&bucket) {
        None => (bucket, None),
        Some(Ok(opened)) => (opened.binding.clone(), Some(remote_bucket(opened))),
        Some(Err(())) => {
            let _ = reply.send(Err(
                "R2: the opened bucket's settings do not read".to_string()
            ));
            return;
        }
    };
    let working = caller.lane.as_ref().map(|lane| lane.work.enter());
    let op = match wire_op(&bridge, &owner, call) {
        Ok(op) => op,
        Err(failure) => {
            let _ = reply.send(Err(failure));
            return;
        }
    };
    let message = v1::FromEngine {
        cell: owner.cell.clone(),
        epoch: owner.epoch,
        req_id: owner.req_id,
        msg: Some(FromMsg::R2(v1::R2Op {
            ticket: None,
            bucket,
            op: Some(op),
            remote,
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
        let _ = reply.send(Err("R2: the Durable Object is stopping".to_string()));
        return;
    };
    let leaving = async {
        match &caller.lane {
            Some(lane) => lane.leaving().await,
            None => std::future::pending().await,
        }
    };
    tokio::pin!(leaving);
    let mut withdrawn = false;
    let answer = loop {
        tokio::select! {
            biased;
            answered = call.answer() => match answered {
                Ok(answer) => break Some(answer),
                Err(_) => return,
            },
            _ = &mut leaving => break None,
            _ = reply.closed(), if !withdrawn => {
                withdrawn = true;
                call.cancel(Withdrawal::CallerGone).await;
            }
        }
    };
    drop(working);
    let Some(answer) = answer else {
        let _ = reply.send(Err("R2: the Durable Object is stopping".to_string()));
        return;
    };
    let answered = answered(&bridge, &owner, answer);
    if let Err(Ok(unread)) = reply.send(answered) {
        drop(unread);
    }
}

fn remote_bucket(opened: OpenedR2Bucket) -> v1::R2RemoteBucket {
    v1::R2RemoteBucket {
        opener: opened.opener,
        binding: opened.binding,
        endpoint: opened.endpoint,
        bucket: opened.bucket,
        region: opened.region,
        access_key_id: opened.access_key_id,
        secret_access_key: opened.secret_access_key,
    }
}

fn wire_op(bridge: &Bridge, owner: &Owner, call: R2Call) -> Result<Op, String> {
    let json = |text: String| Bytes::from(text.into_bytes());
    Ok(match call {
        R2Call::Head { key } => Op::Head(v1::R2Head { key }),
        R2Call::Get { key, options } => Op::Get(v1::R2Get {
            key,
            options_json: json(options),
        }),
        R2Call::Put { key, body, options } => Op::Put(v1::R2Put {
            key,
            body: Some(put_body(bridge, owner, body)?),
            options_json: json(options),
        }),
        R2Call::Delete { keys } => Op::Delete(v1::R2Delete { keys }),
        R2Call::List { options } => Op::List(v1::R2List {
            options_json: json(options),
        }),
        R2Call::MultipartBegin { key, options } => Op::MpBegin(v1::R2MultipartBegin {
            key,
            options_json: json(options),
        }),
        R2Call::MultipartResume { key, upload_id } => {
            Op::MpResume(v1::R2MultipartResume { key, upload_id })
        }
        R2Call::MultipartPart {
            key,
            upload_id,
            part_number,
            body,
        } => Op::MpPart(v1::R2MultipartPart {
            upload_id,
            part_number,
            body: Some(put_body(bridge, owner, R2Body::Bytes(body))?),
            key,
        }),
        R2Call::MultipartComplete {
            key,
            upload_id,
            part_numbers,
        } => Op::MpComplete(v1::R2MultipartComplete {
            upload_id,
            part_numbers,
            key,
        }),
        R2Call::MultipartAbort { key, upload_id } => {
            Op::MpAbort(v1::R2MultipartAbort { upload_id, key })
        }
    })
}

const INLINE: usize = 64 << 10;

fn put_body(bridge: &Bridge, owner: &Owner, body: R2Body) -> Result<v1::Body, String> {
    let kind = match body {
        R2Body::Bytes(bytes) if bytes.len() > INLINE => {
            let length = bytes.len() as u64;
            let mut out = bridge
                .conn
                .open_stream(owner.clone(), Some(length))
                .map_err(|failure| format!("the R2 body: {failure}"))?;
            let handle = out.handle();
            bridge.runtime.spawn(async move {
                if out.write(Bytes::from(bytes)).await.is_ok() {
                    let _ = out.end();
                }
            });
            Some(v1::body::Kind::Stream(handle))
        }
        R2Body::Bytes(bytes) => {
            let body = RequestBody::Bytes(Bytes::from(bytes));
            let guard = RequestBodyGuard::of(&RequestBody::Bytes(Bytes::new()));
            request_body(bridge, owner, body, guard, true)
                .map_err(|failure| format!("the R2 body: {failure}"))?
        }
        R2Body::Stream(chunks) => Some(v1::body::Kind::Stream(
            bodies::outgoing(&bridge.conn, owner.clone(), &bridge.runtime, chunks)
                .map_err(|failure| format!("the R2 body: {failure}"))?,
        )),
    };
    Ok(v1::Body { kind })
}

fn answered(bridge: &Bridge, owner: &Owner, answer: v1::ToEngine) -> Result<R2Answer, String> {
    let Some(ToMsg::R2Reply(answer)) = answer.msg else {
        return Err("the node answered an R2 call with another message".to_string());
    };
    if let Some(error) = answer.error {
        crate::serve::refuse_body(&bridge.conn, owner, answer.body.as_ref());
        return Err(match error.message.as_str() {
            "" => format!("the R2 call failed ({})", error.kind().as_str_name()),
            message => message.to_string(),
        });
    }
    let Ok(json) = String::from_utf8(answer.result_json.to_vec()) else {
        crate::serve::refuse_body(&bridge.conn, owner, answer.body.as_ref());
        return Err("the node's R2 answer is not UTF-8".to_string());
    };
    let body = match answer.body.and_then(|body| body.kind) {
        None => None,
        Some(v1::body::Kind::Inline(bytes)) => {
            let whole: HttpChunkStream =
                Box::pin(futures_util::stream::once(
                    async move { Ok(bytes.to_vec()) },
                ));
            Some(whole)
        }
        Some(v1::body::Kind::Stream(handle)) => {
            let Some(stream) = bridge.conn.claim(handle, owner) else {
                return Err("the object's body is not an open stream".to_string());
            };
            Some(object_body(stream))
        }
    };
    Ok(R2Answer { json, body })
}

fn object_body(body: RecvStream) -> HttpChunkStream {
    let chunks = futures_util::stream::unfold(Some(body), |body| async move {
        let mut body = body?;
        match body.next().await {
            Ok(Some(chunk)) => Some((Ok(chunk.data.to_vec()), Some(body))),
            Ok(None) => None,
            Err(StreamError::Ended {
                code: StreamCode::Upstream,
                message,
                remote: true,
                ..
            }) if !message.is_empty() => Some((Err(message), None)),
            Err(error) => Some((Err(format!("the object's body failed: {error}")), None)),
        }
    });
    Box::pin(chunks)
}
