use cellobjects::host_channels::FacetReq;
use cellobjects::host_channels::OpenedFacet;
use cellobjects::host_channels::NO_FACETS;
use cellobjects_engine_wire::conn::Owner;
use cellobjects_engine_wire::v1;
use cellobjects_engine_wire::v1::facet::Op;
use cellobjects_engine_wire::v1::from_engine::Msg as FromMsg;
use cellobjects_engine_wire::v1::to_engine::Msg as ToMsg;

use super::Bridge;

pub async fn ask(bridge: Bridge, request: FacetReq) {
    let trace = |fields: &[(&str, &dyn std::fmt::Debug)]| crate::trace::js("facet", None::<u64>, fields);
    match request {
        FacetReq::Open { room, epoch, parent, number, reply } => {
            trace(&[("op", &"open"), ("epoch", &epoch), ("parent", &parent), ("number", &number)]);
            let opened = answer(&bridge, room, epoch, Op::Open(v1::FacetOpen { parent, number })).await;
            drop(reply.send(opened.map(|opened| OpenedFacet { place: opened.place, path: opened.path.into() })));
        }
        FacetReq::Delete { room, epoch, parent, numbers, reply } => {
            trace(&[("op", &"delete"), ("epoch", &epoch), ("parent", &parent), ("numbers", &numbers)]);
            let deleted = answer(&bridge, room, epoch, Op::Delete(v1::FacetDelete { parent, numbers })).await;
            drop(reply.send(deleted.map(drop)));
        }
        FacetReq::Prove { room, epoch, place, reply } => {
            trace(&[("op", &"prove"), ("epoch", &epoch), ("place", &place)]);
            let proven = answer(&bridge, room, epoch, Op::Prove(v1::FacetProve { place })).await;
            drop(reply.send(proven.map(drop)));
        }
        FacetReq::List { room, epoch, parent, reply } => {
            trace(&[("op", &"list"), ("epoch", &epoch), ("parent", &parent)]);
            let listed = answer(&bridge, room, epoch, Op::List(v1::FacetList { parent })).await;
            drop(reply.send(listed.map(|listed| listed.numbers)));
        }
    }
}

async fn answer(bridge: &Bridge, room: String, epoch: u64, op: Op) -> anyhow::Result<v1::FacetReply> {
    let stopping = || anyhow::anyhow!("the calling Durable Object is stopping");
    let owner = Owner { cell: room, epoch, req_id: 0 };
    let lane = bridge.cells.lane(&owner).map_err(|error| anyhow::anyhow!(error.message))?;
    let _working = lane.work.enter();
    let message = v1::FromEngine {
        cell: owner.cell,
        epoch,
        msg: Some(FromMsg::Facet(v1::Facet { op: Some(op) })),
        ..Default::default()
    };
    let started = bridge.calls.start(&bridge.conn, None, message, lane.leaving()).await;
    let mut call = started.ok_or_else(stopping)?;
    let answered = tokio::select! {
        biased;
        answered = call.answer() => answered,
        () = lane.leaving() => return Err(stopping()),
    };
    match answered {
        Ok(v1::ToEngine { msg: Some(ToMsg::FacetReply(mut reply)), .. }) => match reply.error.take() {
            None => Ok(reply),
            Some(error) if error.kind() == v1::ErrorKind::Unsupported => Err(anyhow::anyhow!(NO_FACETS)),
            Some(error) => Err(anyhow::anyhow!(error.message)),
        },
        _ => Err(stopping()),
    }
}
