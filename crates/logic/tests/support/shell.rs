// The scripted core-test harness of tests/alarm_single_flight.rs (`#[path = "support/shell.rs"] mod shell;`).
// Apache-2.0, like the crate it tests. Adapted from Cello's crates/logic/tests/regressions.rs (Apache-2.0,
// Copyright 2026 Ryuz Corp.; based on celld, Copyright 2026 Deno Land Inc.) and a review's harness: a shell that answers every effect at once against an
// in-memory ownership table, except those `hold` selects, which a test answers itself.
#![allow(dead_code, unused_imports)]

use cellobjects_logic::log_tier::LogState;
use cellobjects_logic::wake::{AlarmSnapshot, AlarmSource, PublicationId};
use cellobjects_logic::{
    on_event, pressure, CasOutcome, Channel, Config, Effect, Event, Failure, LeaseCasOutcome,
    LocalCell, NodeLeaseRecord, NodeLeaseSpec, OwnerRecord, OwnershipOnEvict, RestoreOutcome,
    State, Timer,
};
use std::collections::{BTreeMap, VecDeque};

pub const NOW_MS: u64 = 1_800_000_000_000;
pub const MONO_MS: u64 = 1_000;
/// A fleet node with CELLOBJECTS_TTL_MS=30000.
pub const TTL_MS: u64 = 30_000;
pub const DEADLINE_MS: u64 = 15_000;

pub fn config(max_resident: usize) -> Config {
    Config {
        max_resident,
        max_activations: 4,
        max_evictions: 2,
        max_releases: 2,
        max_outbound_websockets: 32,
        ownership_on_evict: OwnershipOnEvict::Release,
        require_node_lease: true,
        peer_protocol: 1,
        operation_deadline_ms: Some(DEADLINE_MS),
        owner_log_recovery_backoff_ms: 1_000,
        owner_log_recovery_attempts: 240,
        alarm_resident_ms: 3_600_000,
        idle_evict_ms: None,
        pressure: pressure::PressureConfig::from_limits(None, Some(0)),
    }
}

/// Wall time that moves with the monotonic clock, as on a healthy box.
pub fn wall(mono: u64) -> u64 {
    NOW_MS + (mono - MONO_MS)
}

/// A shell that completes every effect immediately against an in-memory ownership table, except those `hold`
/// selects, which it keeps unanswered until a test answers them.
pub struct Shell {
    pub state: State,
    pub owners: BTreeMap<String, OwnerRecord>,
    pub next_etag: u64,
    pub hold: fn(&Effect) -> bool,
    pub held: Vec<Effect>,
    pub timers: Vec<(Timer, u64)>,
    /// Every effect seen, in order (for assertions over a whole run).
    pub log: Vec<Effect>,
    /// The shell's clock when each `log` entry was emitted.
    pub log_mono: Vec<u64>,
    pub mono: u64,
    /// The node-log stamp the auto-answered lease writes report (Some(Open) on a fleet node).
    pub stamp: Option<LogState>,
    /// The latest monotonic instant the CORE has seen (only some events carry one, as in lib.rs event_mono_ms).
    pub core_mono: u64,
}

impl Shell {
    pub fn new(max_resident: usize, hold: fn(&Effect) -> bool) -> Self {
        Self {
            state: State::new("n0", config(max_resident)),
            owners: BTreeMap::new(),
            next_etag: 1,
            hold,
            held: Vec::new(),
            timers: Vec::new(),
            log: Vec::new(),
            log_mono: Vec::new(),
            mono: MONO_MS,
            stamp: Some(LogState::Open),
            core_mono: 0,
        }
    }

    pub fn start(&mut self) {
        self.send(Event::StartNodeLease {
            now_ms: wall(self.mono),
            now_mono_ms: self.mono,
            spec: NodeLeaseSpec {
                addr: "n0".into(),
                peer_protocol: 1,
                generation: "g1".into(),
                resume_generation: None,
                ttl_ms: TTL_MS,
            },
        });
        assert!(
            self.state.node_authoritative(),
            "the node acquires its lease"
        );
    }

    pub fn send(&mut self, event: Event) -> Vec<Effect> {
        let mut seen = Vec::new();
        let mut queue = VecDeque::from([event]);
        while let Some(event) = queue.pop_front() {
            let carried = match &event {
                Event::StartNodeLease { now_mono_ms, .. }
                | Event::SelfNodeLeaseRead { now_mono_ms, .. }
                | Event::NodeLeaseCasCompleted { now_mono_ms, .. }
                | Event::RequestAt { now_mono_ms, .. }
                | Event::OutputAt { now_mono_ms, .. }
                | Event::TimerFired { now_mono_ms, .. }
                | Event::AlarmObserved { now_mono_ms, .. }
                | Event::AlarmFinished { now_mono_ms, .. } => Some(*now_mono_ms),
                _ => None,
            };
            if let Some(mono) = carried {
                self.core_mono = self.core_mono.max(mono);
            }
            for effect in on_event(&mut self.state, event) {
                self.state.validate().expect("state invariant");
                if (self.hold)(&effect) {
                    self.held.push(effect.clone());
                } else if let Some(reply) = self.answer(&effect) {
                    queue.push_back(reply);
                }
                self.log.push(effect.clone());
                self.log_mono.push(self.mono);
                seen.push(effect);
            }
            self.state.validate().expect("state invariant");
        }
        seen
    }

    pub fn answer(&mut self, effect: &Effect) -> Option<Event> {
        let mono = self.mono;
        Some(match effect.clone() {
            Effect::ScheduleTimer { timer, at_mono_ms } => {
                self.timers.push((timer, at_mono_ms));
                return None;
            }
            Effect::ReadSelfNodeLease { op, .. } => Event::SelfNodeLeaseRead {
                op,
                now_ms: wall(mono),
                now_mono_ms: mono,
                result: Ok(None),
            },
            Effect::CasNodeLease { op, .. } => Event::NodeLeaseCasCompleted {
                op,
                now_mono_ms: mono,
                result: Ok(LeaseCasOutcome::Applied {
                    etag: format!("lease-{}", self.etag()),
                }),
                // a fleet node's lease carries its open node log's folded state
                stamped_log_state: self.stamp,
            },
            Effect::ReadCapacityPeers { op, .. } => Event::CapacityPeersRead {
                op,
                now_ms: wall(mono),
                result: Ok(Vec::new()),
            },
            Effect::ReadLocalCells => Event::LocalCellsRead {
                result: Ok(Vec::<LocalCell>::new()),
            },
            Effect::ReadOwner { op, cell } => Event::OwnerRead {
                op,
                now_ms: wall(mono),
                result: Ok(self.owners.get(&cell).cloned()),
            },
            Effect::CasOwner { op, cell, epoch, .. } => {
                let etag = self.etag();
                self.owners.insert(
                    cell,
                    OwnerRecord {
                        node: Some("n0".into()),
                        epoch,
                        etag,
                    },
                );
                Event::OwnerCasCompleted {
                    op,
                    result: Ok(CasOutcome::Applied),
                }
            }
            Effect::ReleaseOwner { op, cell, epoch } => {
                let current = self.owners.get(&cell).cloned();
                let applies = current
                    .is_some_and(|record| record.node.as_deref() == Some("n0") && record.epoch == epoch);
                if applies {
                    let etag = self.etag();
                    self.owners.insert(
                        cell,
                        OwnerRecord {
                            node: None,
                            epoch,
                            etag,
                        },
                    );
                }
                Event::OwnerReleased {
                    op,
                    result: Ok(if applies {
                        CasOutcome::Applied
                    } else {
                        CasOutcome::Rejected
                    }),
                }
            }
            Effect::Restore { op, .. } => Event::RestoreCompleted {
                op,
                result: Ok(RestoreOutcome {
                    restored: false,
                    alarm: None,
                }),
            },
            Effect::StartRuntime { op, .. } => Event::RuntimeStarted {
                op,
                isolate: None,
                generation: self.state.current_generation(),
                result: Ok(()),
            },
            Effect::Publish { op, .. } => Event::Published { op, result: Ok(()) },
            Effect::EnsureDurable { op, .. } => Event::DurabilityChecked { op, result: Ok(()) },
            Effect::VerifyOwnership { op, cell, epoch } => {
                let owned = self
                    .owners
                    .get(&cell)
                    .is_some_and(|record| record.node.as_deref() == Some("n0") && record.epoch == epoch);
                Event::OwnershipVerified {
                    op,
                    result: if owned { Ok(()) } else { Err(Failure::Definite) },
                }
            }
            Effect::StopRuntime { op, .. } => Event::RuntimeStopped { op },
            Effect::Complete { .. }
            | Effect::Release { .. }
            | Effect::Halt { .. }
            | Effect::ReconcileWakeEntry { .. }
            | Effect::EvictionAdmission { .. }
            | Effect::EvictionFinished { .. }
            | Effect::CancelCellActivity { .. }
            // the reset's abort, and a successor's adoption (a drain test only asks whether a handoff began)
            | Effect::AbortAlarm { .. }
            | Effect::AdoptReleased { .. } => return None,
            other => panic!("unexpected effect {other:?}"),
        })
    }

    pub fn etag(&mut self) -> String {
        self.next_etag += 1;
        self.next_etag.to_string()
    }

    pub fn at(&mut self, mono: u64) {
        assert!(mono >= self.mono, "time moves forward");
        self.mono = mono;
    }

    /// Fire the latest armed timer matching `pick`, at `mono`.
    pub fn fire_latest(&mut self, mono: u64, pick: impl Fn(&Timer) -> bool) -> Vec<Effect> {
        let timer = self
            .timers
            .iter()
            .rev()
            .find(|(timer, _)| pick(timer))
            .map(|(timer, _)| timer.clone())
            .expect("a matching timer is armed");
        self.at(mono);
        self.send(Event::TimerFired {
            timer,
            now_ms: wall(mono),
            now_mono_ms: mono,
        })
    }

    pub fn renew_timer_at(&self) -> u64 {
        self.timers
            .iter()
            .rev()
            .find(|(timer, _)| matches!(timer, Timer::NodeLeaseRenew { .. }))
            .map(|(_, at)| *at)
            .expect("a renew timer is armed")
    }

    pub fn fence_timer_at(&self) -> u64 {
        self.timers
            .iter()
            .rev()
            .find(|(timer, _)| matches!(timer, Timer::NodeLeaseFence { .. }))
            .map(|(_, at)| *at)
            .expect("a fence timer is armed")
    }

    /// Report `cell`'s alarm at `at_ms` as its runtime does, covered by a wake entry.
    pub fn observe_alarm(&mut self, cell: &str, at_ms: i64) {
        let epoch = self.owners[cell].epoch;
        let alarm = AlarmSnapshot::committed(
            Some(at_ms),
            AlarmSource {
                id: PublicationId { epoch, sequence: 1 },
                position: 1,
            },
        );
        let mono = self.mono;
        self.send(Event::AlarmObserved {
            cell: cell.into(),
            alarm,
            covered: true,
            now_ms: wall(mono),
            now_mono_ms: mono,
        });
    }

    /// Route one request locally and finish its activity.
    pub fn serve(&mut self, request: u64, cell: &str) {
        let mono = self.mono;
        let effects = self.send(Event::RequestAt {
            request,
            cell: cell.into(),
            now_mono_ms: mono,
        });
        assert!(
            effects.iter().any(|effect| matches!(
                effect,
                Effect::Complete { request: r, result: Ok(cellobjects_logic::Route::Local) } if *r == request
            )),
            "request {request} was not served locally: {effects:?}"
        );
        self.send(Event::ActivityFinished { request });
    }

    pub fn take_held(&mut self, pick: impl Fn(&Effect) -> bool) -> Effect {
        let index = self
            .held
            .iter()
            .position(pick)
            .unwrap_or_else(|| panic!("no matching held effect in {:?}", self.held));
        self.held.remove(index)
    }

    pub fn fire_alarms(&self) -> usize {
        self.log
            .iter()
            .filter(|effect| matches!(effect, Effect::FireAlarm { .. }))
            .count()
    }

    /// When the lease write `op` was issued (its anchor).
    pub fn cas_start(&self, op: u64) -> Option<u64> {
        self.log
            .iter()
            .zip(&self.log_mono)
            .rev()
            .find(|(effect, _)| matches!(effect, Effect::CasNodeLease { op: o, .. } if *o == op))
            .map(|(_, at)| *at)
    }

    pub fn halted(&self) -> bool {
        self.log
            .iter()
            .any(|effect| matches!(effect, Effect::Halt { .. }))
    }
}

pub fn is_lease_io(effect: &Effect) -> bool {
    matches!(
        effect,
        Effect::CasNodeLease { .. } | Effect::ReadSelfNodeLease { .. }
    )
}

pub fn fire_due_alarm(shell: &mut Shell, cell: &str) -> (u64, String, u64) {
    shell.serve(1, cell);
    shell.observe_alarm(cell, wall(shell.mono) as i64 - 1);
    let mono = shell.mono;
    shell.fire_latest(mono, |timer| matches!(timer, Timer::CellAlarm { .. }));
    let (op, cell, epoch) = shell
        .held
        .iter()
        .find_map(|effect| match effect {
            Effect::FireAlarm {
                op, cell, epoch, ..
            } => Some((*op, cell.clone(), *epoch)),
            _ => None,
        })
        .expect("the due alarm fires");
    (op, cell, epoch)
}

/// Keep the lease renewed while time passes, as production does (otherwise the node fences for unrelated
/// reasons and every timer under test is moot).
pub fn advance_with_renewals(shell: &mut Shell, to: u64) {
    loop {
        let renew = shell.renew_timer_at();
        if renew > to {
            break;
        }
        shell.fire_latest(renew.max(shell.mono), |timer| {
            matches!(timer, Timer::NodeLeaseRenew { .. })
        });
    }
    shell.at(to);
}

pub fn hold_alarm_io(effect: &Effect) -> bool {
    matches!(
        effect,
        Effect::AwaitDurable { .. } | Effect::FireAlarm { .. }
    )
}

// Upstream #256 / Cello #328: a handler that outlives the operation deadline is still running. No expiry, however
// many, fires a second copy; the copy's own (late) answer settles the alarm.

/// xorshift64*: deterministic, no dependency.
pub struct Rng(pub u64);
impl Rng {
    pub fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.0 = x;
        x.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }
    pub fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}
