// Lines that end in "SHIELD" are new or changed by Reactive Technologies LLC,
// Copyright 2026. What is new in them is under the PolyForm Shield License 1.0.0
// only: see LICENSE at the top of the repository. The other lines stay under the
// licenses that NOTICE and THIRD-PARTY-NOTICES.txt name.

use super::*;
use crate::host_channels::R2Answer; // SHIELD
use crate::host_channels::R2Body; // SHIELD
use crate::host_channels::R2Call; // SHIELD
use crate::host_channels::R2Req; // SHIELD
use crate::host_channels::R2_TX; // SHIELD

const IDLE: Duration = Duration::from_secs(3600);

pub(super) fn op_r2_head(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let bucket_name = args.get(0).to_rust_string_lossy(scope);
    let key = args.get(1).to_rust_string_lossy(scope);
    if let Some(host) = R2_TX.get() { // SHIELD
        let caller = event_context(scope).host_request(); // SHIELD
        let id = asyncrt::enqueue(async move {
            Ok(ask_host(host, caller, bucket_name, R2Call::Head { key }).await?.json) // SHIELD
        });
        rv.set(promise_for(scope, id));
        return;
    }
    rv.set(rejected_promise(scope, "the R2 channel is closed")); // SHIELD
}

pub(super) fn op_r2_get(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let bucket_name = args.get(0).to_rust_string_lossy(scope);
    let key = args.get(1).to_rust_string_lossy(scope);
    if let Some(host) = R2_TX.get() { // SHIELD
        let options = args.get(2).to_rust_string_lossy(scope); // SHIELD
        let caller = event_context(scope).host_request(); // SHIELD
        let answers = answer_bodies(scope); // SHIELD
        let id = asyncrt::enqueue(async move {
            let call = R2Call::Get { key, options }; // SHIELD
            let answer = ask_host(host, caller, bucket_name, call).await?; // SHIELD
            let Some(body) = answer.body else { // SHIELD
                return Ok(answer.json); // SHIELD
            }; // SHIELD
            let mut json = serde_json::from_str::<serde_json::Value>(&answer.json) // SHIELD
                .ok() // SHIELD
                .filter(serde_json::Value::is_object) // SHIELD
                .ok_or_else(|| "R2 get: the host's answer is not a JSON object".to_string())?; // SHIELD
            let stream_id = answers // SHIELD
                .register(HttpStreamSource::Stream(body)) // SHIELD
                .ok_or_else(|| format!("R2 get: {HTTP_STREAM_REGISTRATION_CLOSED}"))?;
            json["streamId"] = serde_json::json!(stream_id.number()); // SHIELD
            Ok(json.to_string()) // SHIELD
        });
        rv.set(promise_for(scope, id));
        return;
    }
    rv.set(rejected_promise(scope, "the R2 channel is closed")); // SHIELD
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct OpenSettings { // SHIELD
    binding: String, // SHIELD
    endpoint: String,
    bucket: String,
    region: Option<String>,
    access_key_id: String,
    secret_access_key: String,
}

const KEY_FIELD_MAX: usize = 256; // SHIELD

pub(super) fn op_r2_remote_open( // SHIELD
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let opener = args.get(0).to_rust_string_lossy(scope); // SHIELD
    let settings = args.get(1).to_rust_string_lossy(scope); // SHIELD
    let opened = if R2_TX.get().is_some() { // SHIELD
        remote_open(opener, &settings) // SHIELD
    } else { // SHIELD
        Err("open(): R2 remote openers need the cellobjects engine under a Go node".to_string()) // SHIELD
    }; // SHIELD
    match opened { // SHIELD
        Ok(opened) => { // SHIELD
            let name = v8::String::new(scope, &opened.name()).unwrap(); // SHIELD
            rv.set(name.into()); // SHIELD
        } // SHIELD
        Err(message) => { // SHIELD
            let message = v8_strings::words(scope, &message); // SHIELD
            let exception = v8::Exception::type_error(scope, message);
            scope.throw_exception(exception);
        }
    }
}

fn remote_open( // SHIELD
    opener: String, // SHIELD
    settings: &str, // SHIELD
) -> std::result::Result<crate::host_channels::OpenedR2Bucket, String> { // SHIELD
    let settings: OpenSettings = from_js::text(settings).map_err(|_| { // SHIELD
        "open(): the settings are binding, endpoint, bucket, region (optional), \
         access_key_id and secret_access_key, each a string" // SHIELD for lines 109-110
            .to_string()
    })?;
    let binding = settings.binding; // SHIELD
    let name_char = |c: char| c == '_' || c == '$' || c.is_ascii_alphanumeric(); // SHIELD
    if binding.is_empty() // SHIELD
        || binding.len() > 128 // SHIELD
        || binding.starts_with(|c: char| c.is_ascii_digit()) // SHIELD
        || !binding.chars().all(name_char) // SHIELD
    { // SHIELD
        return Err( // SHIELD
            "open(): `binding` is not a binding name (a letter, _ or $, then letters, \
                    digits, _ or $; at most 128)" // SHIELD for lines 121-122
                .to_string(),
        );
    }
    if !https_endpoint(&settings.endpoint) { // SHIELD
        return Err(format!(
            "open() {binding}: `endpoint` must be https://HOST[:PORT] (no path, no user, no http)" // SHIELD
        )); // SHIELD
    } // SHIELD
    if !valid_r2_bucket(&settings.bucket) { // SHIELD
        return Err(format!(
            "open() {binding}: `bucket` is not an R2 bucket name (3-63 of a-z 0-9 -, a letter \
             or digit at both ends)" // SHIELD for lines 133-134
        )); // SHIELD
    } // SHIELD
    let region = settings.region.unwrap_or_else(|| "auto".to_string()); // SHIELD
    if !(1..=32).contains(&region.len())
        || !region
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-')
    {
        return Err(format!(
            "open() {binding}: `region` is not a region name (1-32 of a-z 0-9 -)" // SHIELD
        )); // SHIELD
    }
    for (field, value) in [
        ("access_key_id", &settings.access_key_id), // SHIELD
        ("secret_access_key", &settings.secret_access_key), // SHIELD
    ] {
        if value.is_empty()
            || value.len() > KEY_FIELD_MAX // SHIELD
            || !value.chars().all(|c| c.is_ascii_graphic()) // SHIELD
        { // SHIELD
            return Err(format!(
                "open() {binding}: `{field}` must be 1-{KEY_FIELD_MAX} printable ASCII \
                 characters without spaces" // SHIELD for lines 156-157
            )); // SHIELD
        } // SHIELD
    } // SHIELD
    Ok(crate::host_channels::OpenedR2Bucket { // SHIELD
        opener, // SHIELD
        binding, // SHIELD
        endpoint: settings.endpoint, // SHIELD
        bucket: settings.bucket, // SHIELD
        region, // SHIELD
        access_key_id: settings.access_key_id, // SHIELD
        secret_access_key: settings.secret_access_key, // SHIELD
    }) // SHIELD
}

pub(super) fn op_r2_delete(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let bucket_name = args.get(0).to_rust_string_lossy(scope);
    let keys = from_js::value::<Vec<String>>(scope, args.get(1)) // SHIELD
        .map_err(|error| format!("invalid R2 delete key list: {error}"));
    if let Some(host) = R2_TX.get() { // SHIELD
        let event = event_context(scope); // SHIELD
        let caller = event.host_request(); // SHIELD
        let gate = egress_gate_request(&event, cellobjects_engine_logic::Channel::R2); // SHIELD
        let id = asyncrt::enqueue(async move {
            let keys = keys?;
            await_egress_gate(gate).await?;
            ask_host(host, caller, bucket_name, R2Call::Delete { keys }).await?; // SHIELD
            Ok(String::new())
        });
        rv.set(promise_for(scope, id));
        return;
    }
    rv.set(rejected_promise(scope, "the R2 channel is closed")); // SHIELD
}

pub(super) fn op_r2_list(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let bucket_name = args.get(0).to_rust_string_lossy(scope);
    let request_json = args.get(1).to_rust_string_lossy(scope);
    if let Some(host) = R2_TX.get() { // SHIELD
        let caller = event_context(scope).host_request(); // SHIELD
        let id = asyncrt::enqueue(async move {
            let call = R2Call::List { // SHIELD
                options: request_json, // SHIELD
            }; // SHIELD
            Ok(ask_host(host, caller, bucket_name, call).await?.json) // SHIELD
        });
        rv.set(promise_for(scope, id));
        return;
    }
    rv.set(rejected_promise(scope, "the R2 channel is closed")); // SHIELD
}

fn view_bytes(value: v8::Local<v8::Value>) -> Option<Vec<u8>> {
    let view = value.try_cast::<v8::ArrayBufferView>().ok()?;
    let mut bytes = vec![0; view.byte_length()];
    view.copy_contents(&mut bytes);
    Some(bytes)
}

pub(super) fn op_r2_put(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let bucket_name = args.get(0).to_rust_string_lossy(scope);
    let key = args.get(1).to_rust_string_lossy(scope);
    let body = view_bytes(args.get(2));
    if let Some(host) = R2_TX.get() { // SHIELD
        let options = args.get(3).to_rust_string_lossy(scope); // SHIELD
        let event = event_context(scope); // SHIELD
        let caller = event.host_request(); // SHIELD
        let gate = egress_gate_request(&event, cellobjects_engine_logic::Channel::R2); // SHIELD
        let id = asyncrt::enqueue(async move {
            let Some(body) = body else {
                return Err("R2 put: the body must be an ArrayBuffer view".to_string());
            };
            await_egress_gate(gate).await?;
            let call = R2Call::Put { // SHIELD
                key, // SHIELD
                body: R2Body::Bytes(body), // SHIELD
                options, // SHIELD
            }; // SHIELD
            Ok(ask_host(host, caller, bucket_name, call).await?.json) // SHIELD
        });
        rv.set(promise_for(scope, id));
        return;
    }
    rv.set(rejected_promise(scope, "the R2 channel is closed")); // SHIELD
}

pub(super) fn op_r2_put_begin(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let bucket_name = args.get(0).to_rust_string_lossy(scope);
    let key = args.get(1).to_rust_string_lossy(scope);
    let request_json = args.get(2).to_rust_string_lossy(scope);
    if let Some(host) = R2_TX.get() { // SHIELD
        let event = event_context(scope); // SHIELD
        let caller = event.host_request(); // SHIELD
        let gate = egress_gate_request(&event, cellobjects_engine_logic::Channel::R2); // SHIELD
        let holder = holder(scope); // SHIELD
        let id = asyncrt::enqueue(async move {
            reap_host_puts(); // SHIELD
            await_egress_gate(gate).await?;
            let (chunks, body) = tokio::sync::mpsc::channel(1); // SHIELD
            let (reply, answer) = tokio::sync::oneshot::channel(); // SHIELD
            let call = R2Call::Put { // SHIELD
                key, // SHIELD
                body: R2Body::Stream(host_put_body(body)), // SHIELD
                options: request_json, // SHIELD
            }; // SHIELD
            host.send(R2Req { // SHIELD
                caller, // SHIELD
                bucket: bucket_name, // SHIELD
                call, // SHIELD
                reply, // SHIELD
            }) // SHIELD
            .map_err(|_| "the R2 channel is closed".to_string())?; // SHIELD
            let put_id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
            let put = HostPut { // SHIELD
                chunks: Some(chunks), // SHIELD
                answer: Some(answer), // SHIELD
                outcome: None, // SHIELD
                touched: Instant::now(),
            };
            host_puts().lock().unwrap().insert( // SHIELD
                Handle::new(holder, put_id), // SHIELD
                Arc::new(tokio::sync::Mutex::new(put)), // SHIELD
            );
            Ok(put_id.to_string())
        });
        rv.set(promise_for(scope, id));
        return;
    }
    rv.set(rejected_promise(scope, "the R2 channel is closed")); // SHIELD
}

pub(super) fn op_r2_put_chunk(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let put = handle(scope, args.get(0)); // SHIELD
    let chunk = view_bytes(args.get(1));
    let gate = egress_gate_request(&event_context(scope), cellobjects_engine_logic::Channel::R2); // SHIELD
    if R2_TX.get().is_some() { // SHIELD
        let id = asyncrt::enqueue(async move {
            let Some(chunk) = chunk else {
                return Err("R2 put: a body chunk must be an ArrayBuffer view".to_string());
            };
            await_egress_gate(gate).await?;
            let put = host_puts() // SHIELD
                .lock()
                .unwrap()
                .get(&put)
                .cloned()
                .ok_or_else(|| format!("R2 streaming write {put} is not open"))?; // SHIELD
            let mut put = put.lock().await;
            put.touched = Instant::now();
            put.push(chunk).await.map(|()| String::new())
        });
        rv.set(promise_for(scope, id));
        return;
    }
    rv.set(rejected_promise(scope, "the R2 channel is closed")); // SHIELD
}

pub(super) fn op_r2_put_end(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let put = handle(scope, args.get(0)); // SHIELD
    let abort = args.get(1).boolean_value(scope);
    let gate = (!abort).then(|| egress_gate_request(&event_context(scope), cellobjects_engine_logic::Channel::R2)); // SHIELD
    if R2_TX.get().is_some() { // SHIELD
        let id = asyncrt::enqueue(async move {
            let open = host_puts().lock().unwrap().remove(&put); // SHIELD
            let Some(put) = open else { // SHIELD
                return Err(format!("R2 streaming write {put} is not open")); // SHIELD
            };
            let mut put = put.lock().await;
            let refused = match gate { // SHIELD
                None => None, // SHIELD
                Some(gate) => await_egress_gate(gate).await.err(), // SHIELD
            }; // SHIELD
            if abort || refused.is_some() { // SHIELD
                put.chunks = None; // SHIELD
                let _ = put.outcome().await; // SHIELD
                return match refused { // SHIELD
                    Some(error) => Err(error),
                    None => Ok(serde_json::json!({ "stored": false }).to_string()), // SHIELD
                }; // SHIELD
            }
            put.finish().await
        });
        rv.set(promise_for(scope, id));
        return;
    }
    rv.set(rejected_promise(scope, "the R2 channel is closed")); // SHIELD
} // SHIELD

type UploadId = (Application, u64); // SHIELD

static NEXT_ID: AtomicU64 = AtomicU64::new(1);

pub(super) fn op_r2_mp_begin(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let bucket_name = args.get(0).to_rust_string_lossy(scope);
    let key = args.get(1).to_rust_string_lossy(scope);
    let application = application(scope); // SHIELD
    if let Some(host) = R2_TX.get() { // SHIELD
        let options = args.get(2).to_rust_string_lossy(scope); // SHIELD
        let event = event_context(scope); // SHIELD
        let caller = event.host_request(); // SHIELD
        let gate = egress_gate_request(&event, cellobjects_engine_logic::Channel::R2); // SHIELD
        let id = asyncrt::enqueue(async move {
            await_egress_gate(gate).await?;
            let call = R2Call::MultipartBegin { // SHIELD
                key: key.clone(), // SHIELD
                options, // SHIELD
            }; // SHIELD
            let answer = ask_host(host, caller, bucket_name.clone(), call).await?; // SHIELD
            remember_upload(application, &answer.json, bucket_name, key) // SHIELD
        });
        rv.set(promise_for(scope, id));
        return;
    }
    rv.set(rejected_promise(scope, "the R2 channel is closed")); // SHIELD
}

pub(super) fn op_r2_mp_resume(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let bucket_name = args.get(0).to_rust_string_lossy(scope);
    let key = args.get(1).to_rust_string_lossy(scope);
    let upload_id = args.get(2).to_rust_string_lossy(scope);
    let application = application(scope); // SHIELD
    if let Some(host) = R2_TX.get() { // SHIELD
        let caller = event_context(scope).host_request(); // SHIELD
        let id = asyncrt::enqueue(async move {
            let call = R2Call::MultipartResume { // SHIELD
                key: key.clone(), // SHIELD
                upload_id, // SHIELD
            }; // SHIELD
            let answer = ask_host(host, caller, bucket_name.clone(), call).await?; // SHIELD
            remember_upload(application, &answer.json, bucket_name, key) // SHIELD
        });
        rv.set(promise_for(scope, id));
        return;
    }
    rv.set(rejected_promise(scope, "the R2 channel is closed")); // SHIELD
}

pub(super) fn op_r2_mp_part(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let upload_id = args.get(0).integer_value(scope).unwrap_or(0).max(0) as u64;
    let upload: UploadId = (application(scope), upload_id); // SHIELD
    let part_number = args.get(1).integer_value(scope).unwrap_or(0).max(0) as u32;
    let bytes = view_bytes(args.get(2));
    let gate = egress_gate_request(&event_context(scope), cellobjects_engine_logic::Channel::R2); // SHIELD
    if let Some(host) = R2_TX.get() { // SHIELD
        let caller = event_context(scope).host_request(); // SHIELD
        let id = asyncrt::enqueue(async move {
            let Some(bytes) = bytes else {
                return Err(format!(
                    "R2 multipart part {part_number} of upload {upload_id} must be an ArrayBuffer view"
                ));
            };
            await_egress_gate(gate).await?;
            let (bucket_name, key) = upload_of(&upload)?; // SHIELD
            let call = R2Call::MultipartPart { // SHIELD
                key, // SHIELD
                upload_id: upload_id.to_string(), // SHIELD
                part_number, // SHIELD
                body: bytes, // SHIELD
            }; // SHIELD
            Ok(ask_host(host, caller, bucket_name, call).await?.json) // SHIELD
        });
        rv.set(promise_for(scope, id));
        return;
    }
    rv.set(rejected_promise(scope, "the R2 channel is closed")); // SHIELD
}

pub(super) fn op_r2_mp_complete(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let upload_id = args.get(0).integer_value(scope).unwrap_or(0).max(0) as u64;
    let upload: UploadId = (application(scope), upload_id); // SHIELD
    let claimed = from_js::value::<Vec<u32>>(scope, args.get(1)) // SHIELD
        .map_err(|error| format!("invalid R2 multipart part list: {error}"));
    let gate = egress_gate_request(&event_context(scope), cellobjects_engine_logic::Channel::R2); // SHIELD
    if let Some(host) = R2_TX.get() { // SHIELD
        let caller = event_context(scope).host_request(); // SHIELD
        let id = asyncrt::enqueue(async move {
            let claimed = claimed?;
            await_egress_gate(gate).await?;
            let (bucket_name, key) = upload_of(&upload)?; // SHIELD
            let call = R2Call::MultipartComplete { // SHIELD
                key, // SHIELD
                upload_id: upload_id.to_string(), // SHIELD
                part_numbers: claimed, // SHIELD
            }; // SHIELD
            let answer = ask_host(host, caller, bucket_name, call).await?; // SHIELD
            forget_upload(&upload); // SHIELD
            Ok(answer.json) // SHIELD
        });
        rv.set(promise_for(scope, id));
        return;
    }
    rv.set(rejected_promise(scope, "the R2 channel is closed")); // SHIELD
}

pub(super) fn op_r2_mp_abort(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let upload_id = args.get(0).integer_value(scope).unwrap_or(0).max(0) as u64;
    let upload: UploadId = (application(scope), upload_id); // SHIELD
    if let Some(host) = R2_TX.get() { // SHIELD
        let known = host_uploads().lock().unwrap().contains_key(&upload); // SHIELD
        let event = event_context(scope); // SHIELD
        let caller = event.host_request(); // SHIELD
        let gate = // SHIELD
            known.then(|| egress_gate_request(&event, cellobjects_engine_logic::Channel::R2)); // SHIELD
        let id = asyncrt::enqueue(async move {
            let Some(gate) = gate else {
                return Ok(String::new());
            };
            await_egress_gate(gate).await?;
            let Ok((bucket_name, key)) = upload_of(&upload) else { // SHIELD
                return Ok(String::new());
            };
            let call = R2Call::MultipartAbort { // SHIELD
                key, // SHIELD
                upload_id: upload_id.to_string(), // SHIELD
            }; // SHIELD
            ask_host(host, caller, bucket_name, call).await?; // SHIELD
            forget_upload(&upload); // SHIELD
            Ok(String::new())
        });
        rv.set(promise_for(scope, id));
        return;
    }
    rv.set(rejected_promise(scope, "the R2 channel is closed")); // SHIELD
} // SHIELD

async fn ask_host( // SHIELD
    host: &'static tokio::sync::mpsc::UnboundedSender<R2Req>, // SHIELD
    caller: Option<RequestId>, // SHIELD
    bucket: String,
    call: R2Call, // SHIELD
) -> Result<R2Answer, String> { // SHIELD
    let (reply, answer) = tokio::sync::oneshot::channel(); // SHIELD
    host.send(R2Req { // SHIELD
        caller, // SHIELD
        bucket, // SHIELD
        call, // SHIELD
        reply, // SHIELD
    }) // SHIELD
    .map_err(|_| "the R2 channel is closed".to_string())?; // SHIELD
    answer // SHIELD
        .await // SHIELD
        .map_err(|_| "the host dropped the R2 call".to_string())? // SHIELD
} // SHIELD

enum PutChunk { // SHIELD
    Data(Vec<u8>), // SHIELD
    End, // SHIELD
} // SHIELD

fn host_put_body(chunks: tokio::sync::mpsc::Receiver<PutChunk>) -> HttpChunkStream { // SHIELD
    Box::pin(futures_util::stream::unfold(
        Some(chunks),
        |chunks| async move { // SHIELD
            let mut chunks = chunks?; // SHIELD
            match chunks.recv().await { // SHIELD
                Some(PutChunk::Data(bytes)) => Some((Ok(bytes), Some(chunks))), // SHIELD
                Some(PutChunk::End) => None, // SHIELD
                None => Some((Err("the streamed R2 put was not finished".to_string()), None)), // SHIELD
            } // SHIELD
        }, // SHIELD
    )) // SHIELD
} // SHIELD

struct HostPut { // SHIELD
    chunks: Option<tokio::sync::mpsc::Sender<PutChunk>>, // SHIELD
    answer: Option<tokio::sync::oneshot::Receiver<Result<R2Answer, String>>>, // SHIELD
    outcome: Option<Result<String, String>>, // SHIELD
    touched: Instant,
}

impl HostPut { // SHIELD
    async fn outcome(&mut self) -> Result<String, String> { // SHIELD
        if let Some(answer) = self.answer.take() { // SHIELD
            self.outcome = Some(match answer.await { // SHIELD
                Ok(answer) => answer.map(|answer| answer.json), // SHIELD
                Err(_) => Err("the host dropped the R2 put".to_string()), // SHIELD
            }); // SHIELD
        } // SHIELD
        self.outcome // SHIELD
            .clone() // SHIELD
            .unwrap_or_else(|| Err("the R2 put has no answer".to_string())) // SHIELD
    } // SHIELD

    async fn push(&mut self, chunk: Vec<u8>) -> Result<(), String> {
        if let Some(chunks) = &self.chunks { // SHIELD
            if chunks.send(PutChunk::Data(chunk)).await.is_ok() { // SHIELD
                return Ok(());
            }
        }
        self.chunks = None; // SHIELD
        match self.outcome().await { // SHIELD
            Err(error) => Err(error),
            Ok(_) => Err("the host answered the R2 put before its body ended".to_string()), // SHIELD
        } // SHIELD
    } // SHIELD

    async fn finish(&mut self) -> Result<String, String> {
        if let Some(chunks) = self.chunks.take() { // SHIELD
            let _ = chunks.send(PutChunk::End).await; // SHIELD
        } // SHIELD
        self.outcome().await // SHIELD
    } // SHIELD
} // SHIELD

static HOST_PUTS: OnceLock<Open<Handle, HostPut>> = OnceLock::new(); // SHIELD

fn host_puts() -> &'static Open<Handle, HostPut> { // SHIELD
    HOST_PUTS.get_or_init(|| std::sync::Mutex::new(HashMap::new())) // SHIELD
}

fn reap_host_puts() { // SHIELD
    host_puts().lock().unwrap().retain(|_, put| { // SHIELD
        !put.try_lock() // SHIELD
            .is_ok_and(|put| put.touched.elapsed() >= IDLE)
    });
}

struct HostUpload { // SHIELD
    bucket_name: String,
    key: String,
    touched: Instant,
}

static HOST_UPLOADS: OnceLock<std::sync::Mutex<HashMap<UploadId, HostUpload>>> = OnceLock::new(); // SHIELD

fn host_uploads() -> &'static std::sync::Mutex<HashMap<UploadId, HostUpload>> { // SHIELD
    HOST_UPLOADS.get_or_init(|| std::sync::Mutex::new(HashMap::new())) // SHIELD
}

fn remember_upload( // SHIELD
    application: Application, // SHIELD
    answer: &str, // SHIELD
    bucket_name: String,
    key: String,
) -> Result<String, String> {
    let upload_id = answer.trim(); // SHIELD
    let number = upload_id // SHIELD
        .parse::<u64>()
        .map_err(|_| format!("the host answered an R2 upload id that is not a number: {upload_id:?}"))?; // SHIELD
    let mut uploads = host_uploads().lock().unwrap(); // SHIELD
    uploads.retain(|_, upload| upload.touched.elapsed() < IDLE); // SHIELD
    uploads.insert( // SHIELD
        (application, number), // SHIELD
        HostUpload { // SHIELD
            bucket_name,
            key,
            touched: Instant::now(),
        },
    );
    Ok(upload_id.to_string())
}

fn upload_of(id: &UploadId) -> Result<(String, String), String> { // SHIELD
    let mut uploads = host_uploads().lock().unwrap(); // SHIELD
    let upload = uploads // SHIELD
        .get_mut(id)
        .ok_or_else(|| format!("R2 multipart upload {} is not open", id.1))?; // SHIELD
    upload.touched = Instant::now(); // SHIELD
    Ok((upload.bucket_name.clone(), upload.key.clone())) // SHIELD
} // SHIELD

fn forget_upload(id: &UploadId) { // SHIELD
    host_uploads().lock().unwrap().remove(id); // SHIELD
}

pub(crate) fn https_endpoint(endpoint: &str) -> bool {
    let Some(rest) = endpoint.strip_prefix("https://") else {
        return false;
    };
    let authority = rest.strip_suffix('/').unwrap_or(rest);
    let (host, port) = match authority.rsplit_once(':') {
        Some((host, port)) => (host, Some(port)),
        None => (authority, None),
    };
    !host.is_empty()
        && host.len() <= 253
        && host.split('.').all(|label| {
            !label.is_empty() && label.chars().all(|c| c.is_ascii_alphanumeric() || c == '-')
        })
        && port.is_none_or(|port| {
            !port.is_empty()
                && port.len() <= 5
                && port.chars().all(|c| c.is_ascii_digit())
                && port
                    .parse::<u32>()
                    .is_ok_and(|port| (1..=65535).contains(&port))
        })
}

pub(crate) fn valid_r2_bucket(name: &str) -> bool {
    let ok = |c: char| c.is_ascii_lowercase() || c.is_ascii_digit();
    (3..=63).contains(&name.len())
        && name.chars().all(|c| ok(c) || c == '-')
        && name.starts_with(ok)
        && name.ends_with(ok)
}

pub(crate) type Open<K, T> = std::sync::Mutex<HashMap<K, Arc<tokio::sync::Mutex<T>>>>; // SHIELD
