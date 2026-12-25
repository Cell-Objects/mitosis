// Lines that end in "SHIELD" are new or changed by Reactive Technologies LLC,
// Copyright 2026. What is new in them is under the PolyForm Shield License 1.0.0
// only: see LICENSE at the top of the repository. The other lines stay under the
// licenses that NOTICE and THIRD-PARTY-NOTICES.txt name.

use anyhow::anyhow;
use anyhow::Context;
use anyhow::Result;
use base64::Engine;

use crate::engine_api::QueueBatch;
use crate::engine_api::QueueContentType;
use crate::engine_api::QueueMessage;
use crate::engine_api::QueueMetrics;
use crate::generation::GenerationId;
use crate::host_channels::QueueDispatchReq;
use crate::host_channels::QueueLeaseRef;

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct QueueDispatchEnvelope {
    lease_id: String,
    leases: Vec<QueueLeaseRef>,
    messages: Vec<QueueWireMessage>,
    metrics: QueueWireMetrics,
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct QueueWireMessage {
    id: String,
    timestamp_ms: i64,
    body_base64: String,
    content_type: String,
    attempts: u16,
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct QueueWireMetrics {
    backlog_count: f64,
    backlog_bytes: f64,
    oldest_message_timestamp_ms: Option<i64>,
}

pub(crate) fn dispatch_request(
    generation: GenerationId,
    scope: String,
    script: String,
    queue: String,
    envelope: &str,
) -> Result<QueueDispatchReq> {
    let envelope: QueueDispatchEnvelope =
        serde_json::from_str(envelope).context("invalid Queue dispatch envelope")?;
    let mut messages = Vec::with_capacity(envelope.messages.len());
    for message in envelope.messages {
        let content_type = match message.content_type.as_str() {
            "text" => QueueContentType::Text,
            "bytes" => QueueContentType::Bytes,
            "json" => QueueContentType::Json,
            "v8" => QueueContentType::V8,
            other => return Err(anyhow!("invalid Queue content type {other:?}")),
        };
        let body = base64::engine::general_purpose::STANDARD
            .decode(&message.body_base64)
            .context("invalid Queue message body")?;
        messages.push(QueueMessage {
            id: message.id,
            timestamp_ms: message.timestamp_ms,
            body,
            content_type,
            attempts: message.attempts,
        });
    }
    anyhow::ensure!(
        messages.len() == envelope.leases.len()
            && messages
                .iter()
                .zip(&envelope.leases)
                .all(|(message, lease)| message.id == lease.message_id),
        "a Queue dispatch must carry one matching lease per message"
    );
    Ok(QueueDispatchReq {
        caller: None, // SHIELD
        handed: None, // SHIELD
        generation,
        scope,
        script,
        lease_id: envelope.lease_id,
        leases: envelope.leases,
        batch: QueueBatch {
            queue,
            messages,
            metrics: QueueMetrics {
                backlog_count: envelope.metrics.backlog_count,
                backlog_bytes: envelope.metrics.backlog_bytes,
                oldest_message_timestamp_ms: envelope.metrics.oldest_message_timestamp_ms,
            },
        },
    })
}

pub(crate) fn run(request: &serde_json::Value) -> Result<serde_json::Value> {
    let integer = |object: &serde_json::Value, name: &str| -> Result<i64> {
        object
            .get(name)
            .and_then(serde_json::Value::as_i64)
            .ok_or_else(|| anyhow!("Queue policy input has no integer {name}"))
    };
    let optional_integer = |object: &serde_json::Value, name: &str| -> Result<Option<i64>> {
        match object.get(name) {
            None | Some(serde_json::Value::Null) => Ok(None),
            Some(value) => value
                .as_i64()
                .map(Some)
                .ok_or_else(|| anyhow!("Queue policy input {name} is not an integer")),
        }
    };

    match request.get("op").and_then(serde_json::Value::as_str) {
        Some("rearm") => Ok(serde_json::json!(cellobjects_engine_logic::queue::rearm( // SHIELD
            integer(request, "now")?,
            optional_integer(request, "batchDeadline")?,
            optional_integer(request, "earliestVisible")?,
            optional_integer(request, "earliestLeaseExpiry")?,
            optional_integer(request, "nextSweep")?,
        ))),
        Some("capacity") => {
            let active = usize::try_from(integer(request, "active")?)
                .map_err(|_| anyhow!("Queue active concurrency is out of range"))?;
            let maximum = u16::try_from(integer(request, "maximum")?)
                .map_err(|_| anyhow!("Queue max concurrency is out of range"))?;
            Ok(serde_json::json!(
                cellobjects_engine_logic::queue::can_install_lease(active, maximum,) // SHIELD
            ))
        }
        Some("retries") => {
            let now = integer(request, "now")?;
            let entries = request
                .get("entries")
                .and_then(serde_json::Value::as_array)
                .ok_or_else(|| anyhow!("Queue retry policy has no entries"))?;
            let mut results = Vec::with_capacity(entries.len());
            for entry in entries {
                let seconds = |name: &str| -> Result<Option<u32>> {
                    optional_integer(entry, name)?
                        .map(|value| {
                            u32::try_from(value)
                                .map_err(|_| anyhow!("Queue retry {name} is out of range"))
                        })
                        .transpose()
                };
                let attempt = u16::try_from(integer(entry, "attempt")?)
                    .map_err(|_| anyhow!("Queue retry attempt is out of range"))?;
                let max_retries = u16::try_from(integer(entry, "maxRetries")?)
                    .map_err(|_| anyhow!("Queue maxRetries is out of range"))?;
                results.push(serde_json::json!({
                    "at": cellobjects_engine_logic::queue::retry_at( // SHIELD
                        now,
                        seconds("explicitSeconds")?,
                        seconds("configuredSeconds")?,
                    ),
                    "exhausted": cellobjects_engine_logic::queue::exhausted(attempt, max_retries), // SHIELD
                }));
            }
            Ok(serde_json::Value::Array(results))
        }
        Some("expiry") => {
            let now = integer(request, "now")?;
            let entries = request
                .get("entries")
                .and_then(serde_json::Value::as_array)
                .ok_or_else(|| anyhow!("Queue expiry policy has no entries"))?;
            let mut results = Vec::with_capacity(entries.len());
            for entry in entries {
                let prior_failures = u16::try_from(integer(entry, "priorFailures")?)
                    .map_err(|_| anyhow!("Queue priorFailures is out of range"))?;
                let max_retries = u16::try_from(integer(entry, "maxRetries")?)
                    .map_err(|_| anyhow!("Queue maxRetries is out of range"))?;
                let configured = optional_integer(entry, "configuredSeconds")?
                    .map(|value| {
                        u32::try_from(value)
                            .map_err(|_| anyhow!("Queue retry delay is out of range"))
                    })
                    .transpose()?;
                let purge = entry
                    .get("purgeOnSettle")
                    .and_then(serde_json::Value::as_bool)
                    .ok_or_else(|| anyhow!("Queue expiry has no purgeOnSettle"))?;
                let expired = cellobjects_engine_logic::queue::expire_lease( // SHIELD
                    now,
                    prior_failures,
                    max_retries,
                    configured,
                    purge,
                );
                let action = match expired.action {
                    cellobjects_engine_logic::queue::ExpiredLeaseAction::RetryAt(at) => { // SHIELD
                        serde_json::json!({ "kind": "retry", "at": at })
                    }
                    cellobjects_engine_logic::queue::ExpiredLeaseAction::Exhausted => { // SHIELD
                        serde_json::json!({ "kind": "exhausted" })
                    }
                    cellobjects_engine_logic::queue::ExpiredLeaseAction::DeletePurged => { // SHIELD
                        serde_json::json!({ "kind": "delete-purged" })
                    }
                };
                results.push(serde_json::json!({
                    "attempt": expired.attempt,
                    "action": action,
                }));
            }
            Ok(serde_json::Value::Array(results))
        }
        Some("batch") => {
            let now = integer(request, "now")?;
            let max_batch_size = usize::try_from(integer(request, "maxBatchSize")?)
                .map_err(|_| anyhow!("Queue maxBatchSize is out of range"))?;
            let rows = request
                .get("rows")
                .and_then(serde_json::Value::as_array)
                .ok_or_else(|| anyhow!("Queue batch policy has no rows"))?;
            let rows = rows
                .iter()
                .map(|row| {
                    let generation = row
                        .get("leaseGeneration")
                        .and_then(serde_json::Value::as_str)
                        .ok_or_else(|| anyhow!("Queue row has no leaseGeneration"))?
                        .parse::<u64>()
                        .context("Queue leaseGeneration is invalid")?;
                    Ok(cellobjects_engine_logic::queue::BatchRow { // SHIELD
                        seq: integer(row, "seq")?,
                        visible_at: integer(row, "visibleAt")?,
                        lease_generation: generation,
                        leased_until: optional_integer(row, "leasedUntil")?,
                        purge_on_settle: row
                            .get("purgeOnSettle")
                            .and_then(serde_json::Value::as_bool)
                            .ok_or_else(|| anyhow!("Queue row has no purgeOnSettle"))?,
                    })
                })
                .collect::<Result<Vec<_>>>()?;
            let plan = cellobjects_engine_logic::queue::batch_plan(now, &rows, max_batch_size)?; // SHIELD
            Ok(serde_json::json!({
                "leases": plan.leases.into_iter().map(|lease| serde_json::json!({
                    "seq": lease.seq,
                    "generation": lease.generation.to_string(),
                    "reclaimed": lease.reclaimed,
                })).collect::<Vec<_>>(),
                "deletePurged": plan.delete_purged,
            }))
        }
        Some("settlement") => {
            let members =
                |name: &str| -> Result<Vec<cellobjects_engine_logic::queue::LeaseMember<'_>>> { // SHIELD
                    request
                        .get(name)
                        .and_then(serde_json::Value::as_array)
                        .ok_or_else(|| anyhow!("Queue settlement policy has no {name}"))?
                        .iter()
                        .map(|member| {
                            let string = |field: &str| -> Result<&str> {
                                member
                                    .get(field)
                                    .and_then(serde_json::Value::as_str)
                                    .ok_or_else(|| {
                                        anyhow!("Queue settlement member has no {field}") // SHIELD
                                    }) // SHIELD
                            }; // SHIELD
                            Ok(cellobjects_engine_logic::queue::LeaseMember { // SHIELD
                                seq: string("seq")?
                                    .parse::<i64>()
                                    .context("Queue settlement sequence is invalid")?,
                                message_id: string("messageId")?,
                                generation: string("generation")?
                                    .parse::<u64>()
                                    .context("Queue settlement generation is invalid")?,
                            })
                        })
                        .collect()
                };
            let current = members("current")?;
            let submitted = members("submitted")?;
            Ok(serde_json::json!(
                cellobjects_engine_logic::queue::settlement_matches(&current, &submitted,) // SHIELD
            ))
        }
        Some("refusal-pause") => { // SHIELD
            let refusals = u32::try_from(integer(request, "refusals")?) // SHIELD
                .map_err(|_| anyhow!("Queue refusals are out of range"))?; // SHIELD
            Ok(serde_json::json!(
                cellobjects_engine_logic::queue::refusal_pause_ms(refusals) // SHIELD
            ))
        }
        Some("purge") => {
            let now = integer(request, "now")?;
            let rows = request
                .get("rows")
                .and_then(serde_json::Value::as_array)
                .ok_or_else(|| anyhow!("Queue purge policy has no rows"))?
                .iter()
                .map(|row| {
                    Ok(cellobjects_engine_logic::queue::PurgeRow { // SHIELD
                        seq: row
                            .get("seq")
                            .and_then(serde_json::Value::as_str)
                            .ok_or_else(|| anyhow!("Queue purge row has no sequence"))?
                            .parse::<i64>()
                            .context("Queue purge sequence is invalid")?,
                        lease_id_present: row
                            .get("leaseIdPresent")
                            .and_then(serde_json::Value::as_bool)
                            .ok_or_else(|| anyhow!("Queue purge row has no lease state"))?,
                        leased_until: optional_integer(row, "leasedUntil")?,
                    })
                })
                .collect::<Result<Vec<_>>>()?;
            let plan = cellobjects_engine_logic::queue::purge_plan(now, &rows); // SHIELD
            Ok(serde_json::json!({
                "delete": plan.delete.into_iter().map(|seq| seq.to_string()).collect::<Vec<_>>(),
                "markForSettle": plan.mark_for_settle.into_iter().map(|seq| seq.to_string()).collect::<Vec<_>>(),
            }))
        }
        Some(other) => Err(anyhow!("unknown Queue policy operation {other:?}")),
        None => Err(anyhow!("Queue policy input has no op")),
    }
}

fn effective_queue_lease_duration(duration: i64) -> i64 {
    duration
}

fn effective_queue_retention(duration: i64) -> i64 {
    duration
}

fn effective_queue_sweep_batch(rows: usize) -> usize {
    rows
}

fn effective_queue_batch_timeout(duration: i64) -> i64 {
    duration
}

pub(crate) fn consumer_config(config: &crate::js::WorkerConfig) -> Result<serde_json::Value> {
    let consumers: serde_json::Map<String, serde_json::Value> = config
        .queue_consumers
        .iter()
        .map(|registration| {
            let consumer = &registration.config;
            let mut value = serde_json::json!({
                "script": registration.script,
                "maxBatchSize": consumer.max_batch_size,
                "maxBatchTimeoutMs":
                    effective_queue_batch_timeout(i64::from(consumer.max_batch_timeout) * 1000),
                "maxRetries": consumer.max_retries,
            });
            if let Some(queue) = &consumer.dead_letter_queue {
                value["deadLetterQueue"] = serde_json::json!(queue);
            }
            if let Some(limit) = consumer.max_concurrency {
                value["maxConcurrency"] = serde_json::json!(limit);
            }
            if let Some(delay) = consumer.retry_delay {
                value["retryDelaySeconds"] = serde_json::json!(delay);
            }
            (consumer.queue.clone(), value)
        })
        .collect();
    let ms = |duration: std::time::Duration| duration.as_millis().min(i64::MAX as u128) as i64;
    let admission = ms(crate::engine_api::admission_wait()).saturating_mul(2); // SHIELD
    let handler = ms(crate::engine_api::handler_budget());
    let settlement = i64::try_from(crate::engine_api::operation_deadline_ms()?).unwrap_or(i64::MAX); // SHIELD
    let lease = effective_queue_lease_duration(cellobjects_engine_logic::queue::lease_duration_ms( // SHIELD
        admission, handler, settlement,
    ));
    Ok(serde_json::json!({
        "consumers": consumers,
        "leaseDurationMs": lease,
        "limits": {
            "maxMessageBytes": cellobjects_engine_logic::queue::MAX_MESSAGE_BYTES, // SHIELD
            "maxBatchBytes": cellobjects_engine_logic::queue::MAX_SEND_BATCH_BYTES, // SHIELD
            "maxBatchMessages": cellobjects_engine_logic::queue::MAX_BATCH_MESSAGES, // SHIELD
            "producerGroupMs": crate::queue_batching::timing().producer_ms,
            "maxConcurrency": cellobjects_engine_logic::queue::MAX_CONCURRENCY, // SHIELD
            "maxDelaySeconds": cellobjects_engine_logic::queue::MAX_DELAY_SECONDS, // SHIELD
            "retentionMs": effective_queue_retention(cellobjects_engine_logic::queue::RETENTION_MS), // SHIELD
            "sweepBatchRows": effective_queue_sweep_batch(cellobjects_engine_logic::sweep::BATCH_ROWS), // SHIELD
        },
    }))
}
