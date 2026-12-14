// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! Effect dispatch keeps ordinary work off the core's lease timer thread.

use super::{CompletedEffect, EffectFuture, Ownership, TimerArm, TimerSlots};
use crate::ownership_store::now_ms;
use cellobjects_logic::{CasGuard, Event, Failure, LeaseCasOutcome, NodeLeaseRecord, OpId};
use futures_util::stream::FuturesUnordered;
use std::future::Future;
use tokio_util::time::{delay_queue, DelayQueue};

enum EffectJob {
    Spawn(EffectFuture),
    // Lease authority must progress even when the host workers are occupied.
    Lease(EffectFuture),
}

#[cfg(cellobjects_internal_tests)]
impl EffectJob {
    fn into_future(self) -> EffectFuture {
        match self {
            Self::Spawn(future) | Self::Lease(future) => future,
        }
    }
}

pub(crate) enum LeaseRequest {
    ReadSelf {
        op: OpId,
        node: String,
        /// The prior record's expiry for a
        /// renewal's read-back (bounds it); `None` for the initial acquisition.
        authority_expires_ms: Option<u64>,
    },
    Cas {
        op: OpId,
        guard: CasGuard,
        record: NodeLeaseRecord,
        authority_expires_ms: Option<u64>,
    },
}

/// Futures and timer arms emitted by one Actor transition.
#[derive(Default)]
pub struct StepOutput {
    effects: Vec<EffectJob>,
    pub timers: Vec<TimerArm>,
}

impl StepOutput {
    /// Queue ordinary effect work. In production the drain spawns it on the host
    /// runtime immediately after the Actor step, so it runs to completion and
    /// the core polls only its join handle.
    ///
    /// The difference from `spawn_detached` is only visible when a deterministic
    /// driver takes the queue: dropping an unpolled future discards this work
    /// before it starts.
    pub(crate) fn spawn_scoped(
        &mut self,
        future: impl Future<Output = CompletedEffect> + Send + 'static,
    ) {
        self.effects.push(EffectJob::Spawn(Box::pin(future)));
    }

    /// Production behavior is identical to `spawn_scoped`: the work runs to
    /// completion on the host runtime and the core polls only a join handle.
    ///
    /// This method exists because deterministic worlds drop queued futures and
    /// name these tasks by their `actor.rs` spawn site. Starting the work at the
    /// call keeps seeded stop, restore, and durability regressions on their
    /// existing schedules.
    ///
    /// `#[track_caller]` is load-bearing: the simulated spawn records the caller
    /// location as the task's spawn site.
    #[track_caller]
    pub(crate) fn spawn_detached(
        &mut self,
        future: impl Future<Output = CompletedEffect> + Send + 'static,
    ) {
        let task = crate::asyncrt::spawn(future);
        self.spawn_scoped(async move { task.await.expect("actor effect task panicked") });
    }

    pub(crate) fn lease(&mut self, request: LeaseRequest, ownership: &Ownership) {
        let ownership = ownership.clone();
        let future: EffectFuture = match request {
            LeaseRequest::ReadSelf {
                op,
                node,
                authority_expires_ms,
            } => Box::pin(async move {
                // Bounded lease read-back (from Cello, upstream #264). A
                // renewal's read-back that hangs on a stalled store
                // keeps every renewal waiting behind it until the fence timer,
                // with proven authority left: three self-fences seen in production
                // (2026-11-10, 11-17, 12-01) all held this read for 12-15 s. Bound it
                // like the renewal write (half the remaining authority, 250 ms
                // .. 2.5 s) and report a timeout as definite: a read commits
                // nothing, and the core retries from the authority it still
                // holds (`read_self_node_lease`'s Err arm). The fence timer and
                // every expiry check are untouched, so this can only make the
                // node retry sooner, never extend its authority.
                let read_started_mono_ms = crate::asyncrt::mono_ms();
                let bound = authority_expires_ms.map(|expires_ms| {
                    let remaining = expires_ms.saturating_sub(now_ms());
                    std::time::Duration::from_millis((remaining / 2).clamp(250, 2_500))
                });
                let (result, timed_out) = match bound {
                    Some(bound) => {
                        match crate::asyncrt::timeout(bound, ownership.read_self_node_lease(&node))
                            .await
                        {
                            Ok(result) => (result, false),
                            Err(_) => (Err(Failure::Definite), true),
                        }
                    }
                    None => (ownership.read_self_node_lease(&node).await, false),
                };
                // Every read-back is
                // logged with its outcome and duration, like node_lease_attempt;
                // diagnosing a fence hinges on how long this read took.
                let elapsed_ms = crate::asyncrt::mono_ms().saturating_sub(read_started_mono_ms);
                let bound_ms = bound.map(|bound| bound.as_millis() as u64).unwrap_or(0);
                let prior_authority_headroom_ms = authority_expires_ms
                    .map(|expires_ms| expires_ms.saturating_sub(now_ms()))
                    .unwrap_or(0);
                let attempt = if authority_expires_ms.is_some() {
                    "renew"
                } else {
                    "acquire"
                };
                if timed_out {
                    tracing::warn!(
                        event = "node_lease_readback_timeout",
                        %node,
                        attempt,
                        bound_ms,
                        elapsed_ms,
                        prior_authority_headroom_ms,
                        "node lease read-back timed out; retrying from held authority"
                    );
                } else {
                    let outcome = match &result {
                        Ok(Some(_)) => "found",
                        Ok(None) => "absent",
                        Err(Failure::Definite) => "definite_failure",
                        Err(Failure::Ambiguous) => "ambiguous",
                    };
                    if matches!(&result, Ok(Some(_))) {
                        tracing::info!(
                            event = "node_lease_readback",
                            %node,
                            attempt,
                            outcome,
                            elapsed_ms,
                            bound_ms,
                            prior_authority_headroom_ms,
                            "node lease read-back completed"
                        );
                    } else {
                        tracing::warn!(
                            event = "node_lease_readback",
                            %node,
                            attempt,
                            outcome,
                            elapsed_ms,
                            bound_ms,
                            prior_authority_headroom_ms,
                            "node lease read-back found no record of ours"
                        );
                    }
                }
                CompletedEffect::plain(Event::SelfNodeLeaseRead {
                    op,
                    now_ms: now_ms(),
                    now_mono_ms: crate::asyncrt::mono_ms(),
                    result,
                })
            }),
            LeaseRequest::Cas {
                op,
                guard,
                record,
                authority_expires_ms,
            } => Box::pin(async move {
                let attempt_started_mono_ms = crate::asyncrt::mono_ms();
                let node = record.node.clone();
                let candidate_expires_ms = record.expires_ms;
                // Logged before the CAS: with only the completion line, a
                // renewal hung on a storage tail is indistinguishable from
                // a timer that never fired (the n6 fence, 2026-08-11).
                tracing::info!(
                    event = "node_lease_attempt_started",
                    %node,
                    attempt = if authority_expires_ms.is_some() {
                        "renew"
                    } else {
                        "acquire"
                    },
                    prior_authority_headroom_ms = authority_expires_ms
                        .map(|expires_ms| expires_ms.saturating_sub(now_ms()))
                        .unwrap_or(0),
                    "node lease attempt started"
                );
                // A renewal must return while proven authority remains,
                // because only a returned attempt lets the ambiguity
                // read-back run before the watchdog. The 10:15Z R2
                // brownout fenced 9 nodes whose sole hung attempt was
                // still inside the transport's 15 s timeout when the
                // 10 s TTL expired. Bound the attempt to half the
                // remaining authority (capped, floored) and map timeout
                // to Ambiguous — the same conservative outcome a lost
                // response already produces, so safety is unchanged.
                // The stamp survives a timed-out attempt: the backend
                // writes it through the out-parameter synchronously at
                // serialization, before the transport await, so even a
                // dropped future has reported what the possibly-landed
                // body carried.
                let mut stamped_log_state = None;
                let result = match authority_expires_ms {
                    Some(expires_ms) => {
                        let remaining = expires_ms.saturating_sub(now_ms());
                        let bound =
                            std::time::Duration::from_millis((remaining / 2).clamp(250, 2_500));
                        match crate::asyncrt::timeout(
                            bound,
                            ownership.cas_node_lease(guard, record, &mut stamped_log_state),
                        )
                        .await
                        {
                            Ok(result) => result,
                            Err(_) => Err(Failure::Ambiguous),
                        }
                    }
                    None => {
                        ownership
                            .cas_node_lease(guard, record, &mut stamped_log_state)
                            .await
                    }
                };
                let completed_ms = now_ms();
                let elapsed_ms = crate::asyncrt::mono_ms().saturating_sub(attempt_started_mono_ms);
                let prior_authority_headroom_ms = authority_expires_ms
                    .map(|expires_ms| expires_ms.saturating_sub(completed_ms))
                    .unwrap_or(0);
                let candidate_headroom_ms = candidate_expires_ms.saturating_sub(completed_ms);
                let attempt = if authority_expires_ms.is_some() {
                    "renew"
                } else {
                    "acquire"
                };
                let outcome = match &result {
                    Ok(LeaseCasOutcome::Applied { .. }) => "applied",
                    Ok(LeaseCasOutcome::Rejected) => "rejected",
                    Err(Failure::Ambiguous) => "ambiguous",
                    Err(Failure::Definite) => "definite_failure",
                };
                if matches!(&result, Ok(LeaseCasOutcome::Applied { .. })) {
                    tracing::info!(
                        event = "node_lease_attempt",
                        %node,
                        attempt,
                        outcome,
                        elapsed_ms,
                        prior_authority_headroom_ms,
                        candidate_headroom_ms,
                        "node lease attempt completed"
                    );
                } else {
                    tracing::warn!(
                        event = "node_lease_attempt",
                        %node,
                        attempt,
                        outcome,
                        elapsed_ms,
                        prior_authority_headroom_ms,
                        candidate_headroom_ms,
                        "node lease attempt did not apply"
                    );
                }
                CompletedEffect::plain(Event::NodeLeaseCasCompleted {
                    op,
                    now_mono_ms: crate::asyncrt::mono_ms(),
                    result,
                    stamped_log_state,
                })
            }),
        };
        self.effects.push(EffectJob::Lease(future));
    }

    // Binary test harnesses compile the library without cfg(test).
    // cellobjects_internal_tests is never set in a shipped build.
    #[cfg(cellobjects_internal_tests)]
    pub fn take_effects(&mut self) -> Vec<EffectFuture> {
        self.effects.drain(..).map(EffectJob::into_future).collect()
    }

    #[cfg(cellobjects_internal_tests)]
    pub fn effects_is_empty(&self) -> bool {
        self.effects.is_empty()
    }

    // A driver that runs only the newest effect must retain every older job.
    #[cfg(cellobjects_internal_tests)]
    pub fn pop_effect(&mut self) -> Option<EffectFuture> {
        self.effects.pop().map(EffectJob::into_future)
    }

    #[cfg(cellobjects_internal_tests)]
    pub fn effects_len(&self) -> usize {
        self.effects.len()
    }
}

pub(crate) fn drain_step_output(
    out: &mut StepOutput,
    effects: &mut FuturesUnordered<EffectFuture>,
    delays: &mut DelayQueue<TimerArm>,
    timers: &mut TimerSlots<delay_queue::Key>,
) {
    for job in out.effects.drain(..) {
        match job {
            EffectJob::Spawn(future) => {
                // Spawn only at the production drain so deterministic drivers
                // can take the futures and retain their existing schedule.
                let task = crate::asyncrt::spawn(future);
                effects.push(Box::pin(async move {
                    task.await.expect("actor effect task panicked")
                }));
            }
            EffectJob::Lease(future) => effects.push(future),
        }
    }
    for arm in out.timers.drain(..) {
        let delay = std::time::Duration::from_millis(
            arm.at_mono_ms.saturating_sub(crate::asyncrt::mono_ms()),
        );
        let key = delays.insert(arm.clone(), delay);
        if let Some(displaced) = timers.install(&arm, key) {
            delays.remove(&displaced);
        }
    }
}
