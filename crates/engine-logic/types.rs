pub type Ms = i64;

pub type OpId = u64;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Channel {
    Response,
    Fetch,
    WsHibernatable,
    WsSelf,
    Service,
    CellRpc,
    R2,
    Tcp,
    Queue,
    Sync,
}

impl Channel {
    pub fn as_str(self) -> &'static str {
        match self {
            Channel::Response => "response",
            Channel::Fetch => "fetch",
            Channel::WsHibernatable => "ws_hibernatable",
            Channel::WsSelf => "ws_self",
            Channel::Service => "service",
            Channel::CellRpc => "cellrpc",
            Channel::R2 => "r2",
            Channel::Tcp => "tcp",
            Channel::Queue => "queue",
            Channel::Sync => "sync",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RequestError {
    NodeUnavailable,
    ResolveFailed,
    AcquireFailed,
    RestoreFailed,
    RuntimeFailed,
    PublishFailed,
    NodeFenced,
    PeerIncompatible,
    CapacityExhausted,
    DurabilityUnproven,
}
