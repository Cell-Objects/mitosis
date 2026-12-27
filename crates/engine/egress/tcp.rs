use std::convert::Infallible;
use std::sync::Arc;

use bytes::Bytes;
use cellobjects::host_channels::Held;
use cellobjects::host_channels::TcpAbort;
use cellobjects::host_channels::TcpConnectReq;
use cellobjects::host_channels::TcpEnd;
use cellobjects::host_channels::TcpEntry;
use cellobjects::host_channels::TcpOwned;
use cellobjects::host_channels::TcpSide;
use cellobjects::host_channels::Withdrawal;
use cellobjects::js::RequestId;
use cellobjects_engine_wire::conn::Conn;
use cellobjects_engine_wire::conn::EngineSide;
use cellobjects_engine_wire::conn::RecvStream;
use cellobjects_engine_wire::conn::SendStream;
use cellobjects_engine_wire::conn::StreamError;
use cellobjects_engine_wire::v1;
use cellobjects_engine_wire::v1::from_engine::Msg as FromMsg;
use cellobjects_engine_wire::v1::tcp::Op;
use cellobjects_engine_wire::v1::to_engine::Msg as ToMsg;
use cellobjects_engine_wire::v1::StreamCode;
use tokio::sync::mpsc::Sender;
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::sync::watch;

use super::calls::Call;
use super::calls::NotSent;
use super::do_call::failure;
use super::do_call::settled;
use super::do_call::unsent;
use super::Bridge;
use super::Calls;
use crate::cells::Caller;
use crate::cells::Requests;

const CLOSED: &str = "socket is closed";

const NODE_LOST: &str = "the engine lost its node";

pub async fn connect(bridge: Bridge, request: TcpConnectReq) {
    let node = Node {
        conn: bridge.conn,
        requests: bridge.requests,
        calls: bridge.calls,
    };
    carry(node, request).await
}

struct Node {
    conn: Conn<EngineSide>,
    requests: Arc<Requests>,
    calls: Arc<Calls>,
}

async fn carry(node: Node, request: TcpConnectReq) {
    let TcpConnectReq {
        caller,
        gate,
        host,
        port,
        secure,
        owner,
        side,
    } = request;
    let TcpOwned {
        mut entries,
        mut abort,
    } = owner;
    let connect = Ask {
        caller,
        gate,
        op: Op::Connect(v1::TcpConnect {
            hostname: host,
            port: port.into(),
            secure,
            write_stream: 0,
        }),
    };
    let mut wire = Wire {
        node,
        socket: 0,
        out: None,
        old: None,
        call: None,
        answered: false,
    };
    let (how, cut) = tokio::select! {
        biased;
        aborted = &mut abort => match aborted {
            Ok(TcpAbort::Application) => (Withdrawal::Aborted, false),
            Ok(TcpAbort::OwnerCut) => (Withdrawal::CallerGone, true),
            Err(_) => (Withdrawal::CallerGone, false),
        },
        never = wire.run(connect, side, &mut entries) => match never {},
    };
    let left = cut
        || !wire.answered
        || match entries.try_recv() {
            Ok(TcpEntry::End { gate, .. }) => !gate.is_open(),
            Ok(_) => true,
            Err(_) => false,
        };
    drop(entries);
    wire.end(how, left).await;
}

struct Ask {
    caller: Option<RequestId>,
    gate: Held,
    op: Op,
}

struct Wire {
    node: Node,
    socket: u64,
    out: Option<SendStream>,
    old: Option<SendStream>,
    call: Option<(Call, Caller)>,
    answered: bool,
}

impl Wire {
    async fn run(
        &mut self,
        mut ask: Ask,
        mut side: TcpSide,
        entries: &mut UnboundedReceiver<TcpEntry>,
    ) -> Infallible {
        let mut read = None;
        loop {
            let TcpSide {
                opened,
                reads,
                ended,
            } = side;
            match self.ask(ask).await {
                Ok(stream) => read = Some(stream),
                Err(why) => {
                    fail(&ended, &why);
                    let _ = opened.send(Err(why.clone()));
                    drop((reads, read));
                    return refuse(entries, &why).await;
                }
            }
            let _ = opened.send(Ok(()));
            (ask, side) = tokio::select! {
                biased;
                upgrade = self.write_side(entries, &ended) => upgrade,
                never = read_side(&mut read, reads, &ended) => match never {},
            };
        }
    }

    async fn ask(&mut self, ask: Ask) -> Result<RecvStream, String> {
        let asked = self.asked(ask).await;
        let sent = self.call.take().is_some();
        let old = self.old.take();
        asked.map_err(|why| {
            let out = self.out.take();
            let old = if sent { old } else { out };
            old.and_then(|old| told(&old.error()?)).unwrap_or(why)
        })
    }

    async fn asked(&mut self, ask: Ask) -> Result<RecvStream, String> {
        let Ask { caller, gate, op } = ask;
        self.released(gate).await?;
        let caller = self.node.requests.get(caller).ok_or_else(|| {
            let what = match op {
                Op::Connect(_) => "connect()",
                Op::StartTls(_) => "startTls()",
            };
            format!("{what} needs a running request: the one that called it has ended")
        })?;
        let message = v1::FromEngine {
            cell: caller.owner.cell.clone(),
            epoch: caller.owner.epoch,
            req_id: caller.owner.req_id,
            msg: Some(FromMsg::Tcp(v1::Tcp { op: Some(op) })),
            ..Default::default()
        };
        let working = caller.lane.as_ref().map(|lane| lane.work.enter());
        let call = tokio::select! {
            biased;
            why = failed(&self.out) => return Err(why),
            call = self.node.calls.try_start_with(
                &self.node.conn,
                caller.lane.clone(),
                message,
                None,
                std::future::pending(),
            ) => call,
        };
        let (call, out) = call.map_err(|not_sent| match not_sent {
            NotSent::Gone if caller.lane.is_none() => NODE_LOST.to_string(),
            not_sent => unsent(not_sent).to_string(),
        })?;
        self.old = self.out.replace(out);
        let (call, caller) = self.call.insert((call, caller));
        let answer = settled(call, caller, None, std::future::pending()).await;
        drop(working);
        let reply = match answer {
            Some(Ok(v1::ToEngine {
                msg: Some(ToMsg::TcpReply(reply)),
                ..
            })) => reply,
            Some(Ok(_)) => return Err("the node answered with another message".to_string()),
            Some(Err(error)) => return Err(error.to_string()),
            None => return Err(NODE_LOST.to_string()),
        };
        if let Some(error) = &reply.error {
            return Err(failure(error).to_string());
        }
        self.socket = reply.socket;
        let read = self.node.conn.claim(reply.read_stream, &caller.owner);
        read.ok_or_else(|| "the node answered without a stream to read".to_string())
    }

    async fn write_side(
        &mut self,
        entries: &mut UnboundedReceiver<TcpEntry>,
        ended: &watch::Sender<TcpEnd>,
    ) -> (Ask, TcpSide) {
        let why = loop {
            self.answered = true;
            let entry = tokio::select! {
                biased;
                why = failed(&self.out) => {
                    fail(ended, &why);
                    break why;
                }
                Some(entry) = entries.recv() => entry,
            };
            self.answered = false;
            let (done, answer) = match entry {
                TcpEntry::Write { gate, bytes, done } => (done, self.write(gate, bytes).await),
                TcpEntry::End { gate, done } => (done, self.finish(gate).await),
                TcpEntry::Upgrade {
                    caller,
                    gate,
                    server_name,
                    flushed,
                    next,
                } => {
                    let _ = flushed.send(Ok(()));
                    let op = Op::StartTls(v1::TcpStartTls {
                        socket: self.socket,
                        server_name,
                        write_stream: 0,
                    });
                    return (Ask { caller, gate, op }, next);
                }
            };
            if let Err(why) = &answer {
                fail(ended, why);
            }
            let _ = done.send(answer.clone());
            match answer {
                Ok(()) if self.out.is_none() => break CLOSED.to_string(),
                Ok(()) => {}
                Err(why) => break why,
            }
        };
        match refuse(entries, &why).await {}
    }

    async fn write(&mut self, gate: Held, bytes: Bytes) -> Result<(), String> {
        self.released(gate).await?;
        let out = self.out.as_mut().ok_or(CLOSED)?;
        let written = async {
            out.write(bytes).await?;
            out.written().await
        };
        written.await.map_err(|error| reason(&error))
    }

    async fn finish(&mut self, gate: Held) -> Result<(), String> {
        self.released(gate).await?;
        let out = self.out.take().ok_or(CLOSED)?;
        out.finish().await.map_err(|error| reason(&error))
    }

    async fn released(&mut self, gate: Held) -> Result<(), String> {
        tokio::select! {
            biased;
            why = failed(&self.out) => return Err(why),
            answer = gate.answer() => answer,
        }
        .inspect_err(|_| {
            if let Some(out) = self.out.take() {
                out.reset(StreamCode::Cancelled, "the output gate refused");
            }
        })
    }

    async fn end(mut self, how: Withdrawal, left: bool) {
        let code = match how {
            Withdrawal::Aborted => StreamCode::Cancelled,
            Withdrawal::CallerGone if left => StreamCode::Closed,
            Withdrawal::CallerGone => StreamCode::Finished,
        };
        if let Some((call, _)) = &mut self.call {
            call.cancel(how).await;
        }
        for out in [self.out, self.old].into_iter().flatten() {
            out.reset(code, "");
        }
        if let Some((mut call, caller)) = self.call {
            let late = settled(&mut call, &caller, None, std::future::pending()).await;
            if let Some(Ok(late)) = late {
                super::orphan(&self.node.conn, late);
            }
        }
    }
}

async fn failed(out: &Option<SendStream>) -> String {
    let Some(out) = out else {
        return std::future::pending().await;
    };
    out.gone().await;
    out.error()
        .map_or_else(|| CLOSED.to_string(), |error| reason(&error))
}

async fn read_side(
    read: &mut Option<RecvStream>,
    reads: Sender<Bytes>,
    ended: &watch::Sender<TcpEnd>,
) -> Infallible {
    if let Some(stream) = read {
        tokio::select! {
            biased;
            () = reads.closed() => {}
            end = hand_on(stream, &reads) => match end {
                Ok(()) => {
                    ended.send_if_modified(|end| {
                        let open = *end == TcpEnd::Open;
                        if open {
                            *end = TcpEnd::Done;
                        }
                        open
                    });
                }
                Err(error) => fail(ended, &reason(&error)),
            },
        }
    }
    *read = None;
    drop(reads);
    std::future::pending().await
}

async fn hand_on(stream: &mut RecvStream, reads: &Sender<Bytes>) -> Result<(), StreamError> {
    while let Ok(room) = reads.reserve().await {
        match stream.next().await? {
            Some(chunk) => room.send(chunk.data.clone()),
            None => return Ok(()),
        }
    }
    std::future::pending().await
}

async fn refuse(entries: &mut UnboundedReceiver<TcpEntry>, why: &str) -> Infallible {
    while let Some(entry) = entries.recv().await {
        let answer = match entry {
            TcpEntry::Write { done, .. } | TcpEntry::End { done, .. } => done,
            TcpEntry::Upgrade { flushed, next, .. } => {
                fail(&next.ended, why);
                let _ = next.opened.send(Err(why.to_string()));
                flushed
            }
        };
        let _ = answer.send(Err(why.to_string()));
    }
    std::future::pending().await
}

fn fail(ended: &watch::Sender<TcpEnd>, why: &str) {
    ended.send_if_modified(|end| {
        let first = !matches!(end, TcpEnd::Failed(_));
        if first {
            *end = TcpEnd::Failed(why.to_string());
        }
        first
    });
}

fn reason(error: &StreamError) -> String {
    told(error).unwrap_or_else(|| error.to_string())
}

fn told(error: &StreamError) -> Option<String> {
    match error {
        StreamError::Ended { message, .. } if !message.is_empty() => Some(message.clone()),
        StreamError::Ended { .. } | StreamError::Conn(_) => None,
    }
}

