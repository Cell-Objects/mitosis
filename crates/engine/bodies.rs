use bytes::Bytes;
use cellobjects::host_channels::Withdrawal;
use cellobjects::js::HttpChunkStream;
use cellobjects::js::RpcData;
use cellobjects_engine_wire::conn::Conn;
use cellobjects_engine_wire::conn::EngineSide;
use cellobjects_engine_wire::conn::Error;
use cellobjects_engine_wire::conn::RecvStream;
use cellobjects_engine_wire::conn::Responder;
use cellobjects_engine_wire::conn::SendStream;
use cellobjects_engine_wire::conn::StreamError;
use cellobjects_engine_wire::conn::Upload as Named;
use cellobjects_engine_wire::v1;
use cellobjects_engine_wire::v1::StreamCode;
use futures_util::StreamExt;

pub fn incoming(body: RecvStream) -> HttpChunkStream {
    chunks(body, |error| format!("the request body failed: {error}"))
}

pub fn response(body: RecvStream) -> HttpChunkStream {
    chunks(body, |_| RESPONSE_CUT.to_string())
}

const RESPONSE_CUT: &str = "response stream: error decoding response body";

pub fn abortable_response(
    body: RecvStream,
    aborted: tokio::sync::oneshot::Receiver<Withdrawal>,
) -> HttpChunkStream {
    reader(Reader {
        body: Some(body),
        aborted: Some(aborted),
        cut: |_| RESPONSE_CUT.to_string(),
    })
}

fn chunks(body: RecvStream, cut: fn(StreamError) -> String) -> HttpChunkStream {
    reader(Reader {
        body: Some(body),
        aborted: None,
        cut,
    })
}

fn reader(reader: Reader) -> HttpChunkStream {
    Box::pin(futures_util::stream::unfold(
        reader,
        |mut reader| async move {
            let next = reader.next().await?;
            Some((next, reader))
        },
    ))
}

struct Reader {
    body: Option<RecvStream>,
    aborted: Option<tokio::sync::oneshot::Receiver<Withdrawal>>,
    cut: fn(StreamError) -> String,
}

enum Step {
    Aborted(bool),
    Read(Result<Option<Vec<u8>>, StreamError>),
}

impl Reader {
    async fn next(&mut self) -> Option<Result<Vec<u8>, String>> {
        loop {
            let Self { body, aborted, .. } = self;
            let reader = body.as_mut()?;
            let fired = async {
                match aborted.as_mut() {
                    Some(aborted) => aborted.await == Ok(Withdrawal::Aborted),
                    None => std::future::pending().await,
                }
            };
            let step = tokio::select! {
                biased;
                fired = fired => Step::Aborted(fired),
                next = reader.next() => Step::Read(next.map(|chunk| chunk.map(|chunk| chunk.data.to_vec()))),
            };
            match step {
                Step::Aborted(fired) => {
                    self.aborted = None;
                    if fired {
                        self.body.take()?.cancel(StreamCode::Cancelled);
                        return Some(Err("the call was aborted".to_string()));
                    }
                }
                Step::Read(Ok(Some(chunk))) => return Some(Ok(chunk)),
                Step::Read(Ok(None)) => {
                    self.body = None;
                    return None;
                }
                Step::Read(Err(error)) => {
                    self.body = None;
                    return Some(Err((self.cut)(error)));
                }
            }
        }
    }
}

impl Drop for Reader {
    fn drop(&mut self) {
        let Some(body) = self.body.take() else {
            return;
        };
        let aborted = self
            .aborted
            .as_mut()
            .is_some_and(|aborted| aborted.try_recv() == Ok(Withdrawal::Aborted));
        if aborted {
            body.cancel(StreamCode::Cancelled);
        } else if cellobjects::http_streams::dropping_unread() {
            body.cancel(StreamCode::Expired);
        }
    }
}

pub enum Upload {
    Whole(Bytes),
    Chunks(HttpChunkStream, Option<u64>),
}

impl Upload {
    pub fn length(&self) -> Option<u64> {
        match self {
            Self::Whole(bytes) => Some(bytes.len() as u64),
            Self::Chunks(_, length) => *length,
        }
    }

    pub async fn write(self, mut out: SendStream) {
        match self {
            Self::Whole(bytes) => {
                if out.write(bytes).await.is_ok() {
                    let _ = out.end();
                }
            }
            Self::Chunks(chunks, _) => pump(out, chunks).await,
        }
    }
}

pub fn name_stream(message: &mut v1::FromEngine, handle: u64) -> bool {
    use v1::from_engine::Msg;
    let kind = Some(v1::body::Kind::Stream(handle));
    let data = v1::RpcData {
        kind: Some(v1::rpc_data::Kind::V8Stream(handle)),
    };
    let body = match &mut message.msg {
        Some(Msg::Fetch(fetch)) => &mut fetch.body,
        Some(Msg::SvcCall(call)) => &mut call.body,
        Some(Msg::KvBlob(blob)) => &mut blob.value,
        Some(Msg::DoCall(v1::DoCall { call: Some(call), .. })) => match call {
            v1::do_call::Call::Fetch(fetch) => &mut fetch.body,
            v1::do_call::Call::Rpc(rpc) => {
                rpc.args = Some(data);
                return true;
            }
        },
        Some(Msg::R2(v1::R2Op { op: Some(op), .. })) => match op {
            v1::r2_op::Op::Put(put) => &mut put.body,
            v1::r2_op::Op::MpPart(part) => &mut part.body,
            _ => return false,
        },
        Some(Msg::Tcp(v1::Tcp { op: Some(op) })) => {
            *match op {
                v1::tcp::Op::Connect(connect) => &mut connect.write_stream,
                v1::tcp::Op::StartTls(start_tls) => &mut start_tls.write_stream,
            } = handle;
            return true;
        }
        Some(Msg::FetchWorkerReply(v1::FetchWorkerReply { response: Some(response), .. }))
        | Some(Msg::FetchCellReply(v1::FetchCellReply { response: Some(response), .. })) => {
            &mut response.body
        }
        Some(Msg::RpcCellReply(reply)) => {
            reply.data = Some(data);
            return true;
        }
        Some(Msg::WsOut(v1::WsOut { frames, .. })) => match frames.as_mut_slice() {
            [v1::WsFrame { kind: Some(v1::ws_frame::Kind::Large(large)), .. }] => {
                large.stream = handle;
                return true;
            }
            _ => return false,
        },
        _ => return false,
    };
    *body = Some(v1::Body { kind });
    true
}

fn named(upload: &Option<Upload>) -> Option<Named<v1::FromEngine>> {
    upload.as_ref().map(|upload| Named {
        length: upload.length(),
        name: name_stream,
    })
}

fn write(upload: Option<Upload>, out: Option<SendStream>) {
    if let (Some(upload), Some(out)) = (upload, out) {
        tokio::spawn(upload.write(out));
    }
}

pub async fn event(conn: &Conn<EngineSide>, message: v1::FromEngine, upload: Option<Upload>) {
    if let Ok(out) = conn.send_with(message, named(&upload)).await {
        write(upload, out);
    }
}

pub async fn reply(
    responder: Responder<EngineSide>,
    message: v1::FromEngine,
    upload: Option<Upload>,
) -> Result<(), Error> {
    let out = responder.reply_with(message, named(&upload)).await?;
    write(upload, out);
    Ok(())
}

pub fn watched(chunks: HttpChunkStream, done: impl FnOnce() + Send + 'static) -> HttpChunkStream {
    struct Done<F: FnOnce()>(Option<F>);
    impl<F: FnOnce()> Drop for Done<F> {
        fn drop(&mut self) {
            if let Some(done) = self.0.take() {
                done();
            }
        }
    }
    let done = Done(Some(done));
    Box::pin(chunks.inspect(move |_| {
        let _held = &done;
    }))
}

async fn pump(mut out: SendStream, mut chunks: HttpChunkStream) {
    loop {
        let next = cellobjects::asyncrt::select_biased! {
            "a reader that left stops a Worker that is quiet, and gets nothing more";
            _ = out.gone() => return,
            next = chunks.next() => next,
        };
        match next {
            Some(Ok(chunk)) => {
                if out.write(Bytes::from(chunk)).await.is_err() {
                    return;
                }
            }
            Some(Err(message)) => return out.reset(StreamCode::Upstream, &message),
            None => {
                let _ = out.end();
                return;
            }
        }
    }
}

pub const RPC_INLINE: usize = 1 << 20;

pub const RPC_MAX: u64 = 33 << 20;

pub fn rpc_data(data: RpcData) -> (v1::RpcData, Option<Upload>) {
    let (kind, upload) = match data {
        RpcData::Json(json) => (Some(v1::rpc_data::Kind::Json(json)), None),
        RpcData::V8(bytes) if bytes.len() <= RPC_INLINE => {
            (Some(v1::rpc_data::Kind::V8(bytes)), None)
        }
        RpcData::V8(bytes) => (None, Some(Upload::Whole(bytes))),
    };
    (v1::RpcData { kind }, upload)
}

pub async fn read_rpc_value(mut stream: RecvStream) -> Result<Bytes, String> {
    let Some(length) = stream.length() else {
        stream.cancel(StreamCode::Limit);
        return Err("an RPC value stream must declare its length".to_string());
    };
    if length > RPC_MAX {
        stream.cancel(StreamCode::Limit);
        return Err(format!(
            "an RPC value of {length} bytes is over the limit of {RPC_MAX} bytes"
        ));
    }
    let length = length as usize;
    let mut value = bytes::BytesMut::with_capacity(length);
    loop {
        let next = stream.next().await;
        match next {
            Ok(Some(chunk)) if value.len() + chunk.data.len() > length => {
                drop(chunk);
                stream.cancel(StreamCode::LengthMismatch);
                return Err(format!(
                    "the RPC value is longer than its declared {length} bytes"
                ));
            }
            Ok(Some(chunk)) => value.extend_from_slice(&chunk.data),
            Ok(None) => return Ok(value.freeze()),
            Err(error) => return Err(format!("the RPC value did not arrive whole: {error}")),
        }
    }
}

