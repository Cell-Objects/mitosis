use cellobjects::host_channels::FacetReq;

pub const UNAVAILABLE: &str = "Durable Object facets are not available on this runtime";

pub fn refuse(request: FacetReq) {
    fn refusal<T>() -> anyhow::Result<T> {
        Err(anyhow::anyhow!(UNAVAILABLE))
    }
    use crate::trace::js as trace;
    match request {
        FacetReq::Open { root, epoch, names, reply } => {
            trace("facet", None::<u64>, &[("op", &"open"), ("root", &root), ("epoch", &epoch), ("names", &names), ("answer", &UNAVAILABLE)]);
            drop(reply.send(refusal()))
        }
        FacetReq::Delete { root, epoch, names, reply } => {
            trace("facet", None::<u64>, &[("op", &"delete"), ("root", &root), ("epoch", &epoch), ("names", &names), ("answer", &UNAVAILABLE)]);
            drop(reply.send(refusal()))
        }
        FacetReq::Prove { stream, epoch, reply } => {
            trace("facet", None::<u64>, &[("op", &"prove"), ("stream", &stream), ("epoch", &epoch), ("answer", &UNAVAILABLE)]);
            drop(reply.send(refusal()))
        }
    }
}
