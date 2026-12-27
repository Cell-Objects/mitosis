use bytes::Bytes;
use cellobjects::host_channels::QueueDispatchReq;
use cellobjects::js::QueueContentType;
use cellobjects_engine_wire::v1;
use cellobjects_engine_wire::v1::from_engine::Msg as FromMsg;
use cellobjects_engine_wire::v1::to_engine::Msg as ToMsg;

use super::calls::NotSent;
use super::do_call::settled;
use super::Bridge;

const SLOW_DISPATCH_VARIABLE: &str = "CELLOBJECTS_ENGINE_TEST_SLOW_QUEUE_DISPATCH_MS";

fn for_room(kind: i32) -> bool {
    matches!(
        v1::ErrorKind::try_from(kind),
        Ok(v1::ErrorKind::NodePressured
            | v1::ErrorKind::NodeFull
            | v1::ErrorKind::CellOverloaded
            | v1::ErrorKind::ShuttingDown)
    )
}

pub fn content_type(kind: QueueContentType) -> v1::QueueContentType {
    match kind {
        QueueContentType::Text => v1::QueueContentType::Text,
        QueueContentType::Bytes => v1::QueueContentType::Bytes,
        QueueContentType::Json => v1::QueueContentType::Json,
        QueueContentType::V8 => v1::QueueContentType::V8,
    }
}

pub async fn dispatch(bridge: Bridge, request: QueueDispatchReq) {
    let QueueDispatchReq {
        caller,
        scope,
        generation,
        script,
        lease_id,
        leases,
        batch,
        handed,
    } = request;
    let tell = |outcome: Result<(), String>| {
        if let Err(why) = &outcome {
            tracing::warn!(event = "queue_dispatch_not_sent", cell = %scope, reason = %why);
        }
        if let Some(handed) = handed {
            let _ = handed.send(outcome);
        }
    };
    if let Some(late) = std::env::var(SLOW_DISPATCH_VARIABLE)
        .ok()
        .and_then(|millis| millis.parse().ok())
    {
        tokio::time::sleep(std::time::Duration::from_millis(late)).await;
    }
    let Some(caller) = bridge
        .requests
        .get(caller)
        .filter(|caller| caller.owner.cell == scope)
    else {
        return tell(Err(
            "no running request of the queue cell raised it".to_string()
        ));
    };
    let owner = caller.owner.clone();
    let working = caller.lane.as_ref().map(|lane| lane.work.enter());
    let message = v1::FromEngine {
        cell: owner.cell.clone(),
        epoch: owner.epoch,
        req_id: owner.req_id,
        msg: Some(FromMsg::QueueDispatch(v1::QueueDispatch {
            ticket: None,
            generation,
            script,
            lease_id,
            leases: leases
                .into_iter()
                .map(|lease| v1::QueueLeaseRef {
                    message_id: lease.message_id,
                    seq: lease.seq,
                    generation: lease.generation,
                })
                .collect(),
            batch: Some(v1::QueueMessages {
                queue: batch.queue,
                messages: batch
                    .messages
                    .into_iter()
                    .map(|message| v1::QueueMessage {
                        id: message.id,
                        timestamp_ms: message.timestamp_ms,
                        body: Bytes::from(message.body),
                        content_type: content_type(message.content_type) as i32,
                        attempts: u32::from(message.attempts),
                    })
                    .collect(),
                metrics: Some(v1::QueueMetrics {
                    backlog_count: batch.metrics.backlog_count,
                    backlog_bytes: batch.metrics.backlog_bytes,
                    oldest_message_timestamp_ms: batch.metrics.oldest_message_timestamp_ms,
                }),
            }),
        })),
        ..Default::default()
    };
    let mut call = match bridge
        .calls
        .try_start(
            &bridge.conn,
            caller.lane.clone(),
            message,
            None,
            std::future::pending(),
        )
        .await
    {
        Ok(call) => call,
        Err(NotSent::Gone) => {
            return tell(Err(
                "the queue cell left, or the connection ended, before it was sent".to_string(),
            ))
        }
        Err(NotSent::Refused(error)) => {
            tracing::warn!(event = "queue_dispatch_unsendable", cell = %scope, reason = %error);
            return;
        }
    };
    let answer = settled(&mut call, &caller, None, std::future::pending()).await;
    drop(working);
    match answer {
        Some(Ok(v1::ToEngine {
            msg: Some(ToMsg::QueueDispatchReply(v1::QueueDispatchReply { error: Some(error) })),
            ..
        })) if for_room(error.kind) => tell(Err(format!("the node refused it: {}", error.message))),
        Some(Ok(v1::ToEngine {
            msg: Some(ToMsg::QueueDispatchReply(v1::QueueDispatchReply { error: Some(error) })),
            ..
        })) => {
            tracing::warn!(event = "queue_dispatch_refused", cell = %scope, kind = error.kind, reason = %error.message);
        }
        Some(Ok(_)) => tell(Ok(())),
        unanswered => {
            let reason = match unanswered {
                Some(Err(failure)) => format!("{failure:#}"),
                _ => "the connection ended".to_string(),
            };
            tracing::warn!(event = "queue_dispatch_unanswered", cell = %scope, reason = %reason);
        }
    }
}
