use cellobjects::host_channels::AskedSave;
use cellobjects::host_channels::GateReq;
use cellobjects::host_channels::Withdrawal;
use cellobjects_engine_logic::Channel;
use cellobjects_engine_logic::RequestError;
use cellobjects_engine_wire::v1;
use cellobjects_engine_wire::v1::from_engine::Msg as FromMsg;
use cellobjects_engine_wire::v1::to_engine::Msg as ToMsg;

use super::Bridge;

pub fn channel(channel: Channel) -> v1::Channel {
    match channel {
        Channel::Response => v1::Channel::Response,
        Channel::Fetch => v1::Channel::Fetch,
        Channel::WsHibernatable => v1::Channel::WsHibernatable,
        Channel::WsSelf => v1::Channel::WsSelf,
        Channel::Service => v1::Channel::Service,
        Channel::CellRpc => v1::Channel::CellRpc,
        Channel::R2 => v1::Channel::R2,
        Channel::Tcp => v1::Channel::Tcp,
        Channel::Queue => v1::Channel::Queue,
        Channel::Sync => v1::Channel::Sync,
    }
}

pub fn refusal(kind: v1::ErrorKind) -> RequestError {
    match kind {
        v1::ErrorKind::DurabilityUnproven => RequestError::DurabilityUnproven,
        v1::ErrorKind::NodeFenced | v1::ErrorKind::GateRefused => RequestError::NodeFenced,
        v1::ErrorKind::CapacityExhausted => RequestError::CapacityExhausted,
        v1::ErrorKind::NodeUnavailable => RequestError::NodeUnavailable,
        v1::ErrorKind::ResolveFailed => RequestError::ResolveFailed,
        v1::ErrorKind::AcquireFailed => RequestError::AcquireFailed,
        v1::ErrorKind::RestoreFailed => RequestError::RestoreFailed,
        v1::ErrorKind::PublishFailed => RequestError::PublishFailed,
        v1::ErrorKind::PeerIncompatible => RequestError::PeerIncompatible,
        _ => RequestError::RuntimeFailed,
    }
}

pub async fn hold(bridge: Bridge, request: GateReq) {
    let GateReq {
        scope,
        ticket,
        request,
        mut reply,
    } = request;
    let caller = bridge.requests.get(request);
    let Some((caller, lane)) = caller.and_then(|caller| {
        let lane = caller.lane.clone()?;
        (lane.cell == scope).then_some((caller, lane))
    }) else {
        tracing::warn!(
            event = "hold_without_request",
            cell = %scope,
            "refused an effect that no running request of its cell raised"
        );
        let _ = reply.send(Err(RequestError::RuntimeFailed));
        return;
    };
    let working = lane.work.enter();
    let message = v1::FromEngine {
        cell: caller.owner.cell.clone(),
        epoch: caller.owner.epoch,
        req_id: caller.owner.req_id,
        msg: Some(FromMsg::HoldOutput(v1::HoldOutput {
            ticket: Some(v1::Ticket {
                id: lane.next_ticket(),
                channel: channel(ticket.channel) as i32,
                positions: Some(v1::GatePositions {
                    write: ticket.save.as_ref().map(AskedSave::position),
                    observed: ticket.observed,
                }),
                sampled_epoch: ticket.epoch,
            }),
        })),
        ..Default::default()
    };
    let Some(mut call) = bridge
        .calls
        .start(
            &bridge.conn,
            Some(lane.clone()),
            message,
            std::future::pending(),
        )
        .await
    else {
        let _ = reply.send(Err(RequestError::RuntimeFailed));
        return;
    };
    let mut withdrawn = false;
    let verdict = loop {
        tokio::select! {
            biased;
            answered = call.answer() => break match answered {
                Ok(v1::ToEngine { msg: Some(ToMsg::HoldOutputReply(answer)), .. }) => {
                    match answer.error {
                        None => Ok(()),
                        Some(refused) => Err(refusal(refused.kind())),
                    }
                }
                _ => return,
            },
            _ = lane.leaving() => break Err(RequestError::RuntimeFailed),
            _ = reply.closed(), if !withdrawn => {
                withdrawn = true;
                call.cancel(Withdrawal::CallerGone).await;
            }
        }
    };
    let is_judged = !withdrawn && !matches!(verdict, Err(RequestError::RuntimeFailed));
    if let Some(save) = ticket.save.filter(|_| is_judged || verdict.is_ok()) {
        save.told();
    }
    drop(working);
    let _ = reply.send(verdict);
}
