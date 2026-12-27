use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use cellobjects::host_channels::Withdrawal;
use cellobjects_engine_wire::conn::Conn;
use cellobjects_engine_wire::conn::EngineSide;
use cellobjects_engine_wire::conn::Error;
use cellobjects_engine_wire::conn::Line;
use cellobjects_engine_wire::conn::Owner;
use cellobjects_engine_wire::conn::SendStream;
use cellobjects_engine_wire::conn::Upload as Named;
use cellobjects_engine_wire::v1;
use cellobjects_engine_wire::v1::from_engine::Msg as FromMsg;

use crate::bodies::Upload;
use crate::cells::Lane;

type Answer = Result<v1::ToEngine, Error>;

#[derive(Default)]
pub struct Calls;

pub struct Call {
    conn: Conn<EngineSide>,
    owner: Owner,
    lane: Option<Arc<Lane>>,
    op: u64,
    cancelled: bool,
    upload: Option<tokio::task::AbortHandle>,
    answer: Option<Pin<Box<dyn Future<Output = Answer> + Send>>>,
}

pub enum NotSent {
    Gone,
    Refused(Error),
}

impl Calls {
    pub async fn start(
        &self,
        conn: &Conn<EngineSide>,
        lane: Option<Arc<Lane>>,
        message: v1::FromEngine,
        gone: impl Future<Output = ()>,
    ) -> Option<Call> {
        self.try_start(conn, lane, message, None, gone).await.ok()
    }

    pub async fn try_start(
        &self,
        conn: &Conn<EngineSide>,
        lane: Option<Arc<Lane>>,
        message: v1::FromEngine,
        upload: Option<Upload>,
        gone: impl Future<Output = ()>,
    ) -> Result<Call, NotSent> {
        let Some(upload) = upload else {
            let sent = self.send(conn, lane, message, None, gone).await;
            return sent.map(|(call, _)| call);
        };
        let length = upload.length();
        let sent = self.try_start_with(conn, lane, message, length, gone).await;
        let (mut call, out) = sent?;
        call.upload = Some(tokio::spawn(upload.write(out)).abort_handle());
        Ok(call)
    }

    pub async fn try_start_with(
        &self,
        conn: &Conn<EngineSide>,
        lane: Option<Arc<Lane>>,
        message: v1::FromEngine,
        length: Option<u64>,
        gone: impl Future<Output = ()>,
    ) -> Result<(Call, SendStream), NotSent> {
        let name = crate::bodies::name_stream;
        let named = Some(Named { length, name });
        let (call, stream) = self.send(conn, lane, message, named, gone).await?;
        Ok((call, stream.expect("a request that names a stream has it")))
    }

    async fn send(
        &self,
        conn: &Conn<EngineSide>,
        lane: Option<Arc<Lane>>,
        message: v1::FromEngine,
        named: Option<Named<v1::FromEngine>>,
        gone: impl Future<Output = ()>,
    ) -> Result<(Call, Option<SendStream>), NotSent> {
        use cellobjects_engine_wire::conn::Envelope as _;
        let owner = message.owner();
        let traced = crate::trace::egress_request(&message);
        let leaving = async {
            match &lane {
                Some(lane) => lane.leaving().await,
                None => std::future::pending().await,
            }
        };
        let started = tokio::select! {
            biased;
            _ = leaving => return Err(NotSent::Gone),
            _ = gone => return Err(NotSent::Gone),
            started = conn.start_with(Line::Handlers, message, named) => started,
        };
        let (op, answer, stream) = match started {
            Ok(started) => started,
            Err(error @ (Error::TooLarge | Error::Misuse(_))) => {
                return Err(NotSent::Refused(error))
            }
            Err(_) => return Err(NotSent::Gone),
        };
        crate::trace::egress_sent(traced, &owner, op);
        let call = Call {
            conn: conn.clone(),
            owner,
            lane,
            op,
            cancelled: false,
            upload: None,
            answer: Some(Box::pin(answer)),
        };
        Ok((call, stream))
    }
}

impl Drop for Call {
    fn drop(&mut self) {
        let Some(lane) = self.lane.clone() else {
            return;
        };
        if let Some(cancel) = self.withdrawal(Withdrawal::CallerGone) {
            lane.event(cancel, self.owner.req_id);
        }
    }
}

impl Call {
    pub async fn answer(&mut self) -> Answer {
        let answer = self.answer.as_mut().expect("a call is answered once");
        let answered = answer.await;
        crate::trace::egress_answer(&self.owner, self.op, &answered);
        self.answer = None;
        answered
    }

    pub fn stop_upload(&mut self) {
        if let Some(upload) = self.upload.take() {
            upload.abort();
        }
    }

    pub fn withdrawn(&self) -> bool {
        self.cancelled
    }

    fn withdrawal(&mut self, why: Withdrawal) -> Option<FromMsg> {
        if std::mem::replace(&mut self.cancelled, true) || self.answer.is_none() {
            return None;
        }
        crate::trace::egress_cancel(&self.owner, self.op);
        Some(FromMsg::CancelEgress(v1::CancelEgress {
            target_op: self.op,
            caller_gone: why == Withdrawal::CallerGone,
        }))
    }

    pub async fn cancel(&mut self, why: Withdrawal) {
        let Some(cancel) = self.withdrawal(why) else {
            return;
        };
        match &self.lane {
            Some(lane) => lane.event(cancel, self.owner.req_id),
            None => {
                let message = v1::FromEngine {
                    req_id: self.owner.req_id,
                    msg: Some(cancel),
                    ..Default::default()
                };
                let _ = self.conn.send(message).await;
            }
        }
    }
}
