// Drain accounting, as Cello 0.3.4 does it. Apache-2.0, like the crate.
// A shutdown drain keeps at most `max_releases` handoffs in flight; `State::validate` asserts it. Upstream overshot it:
// when the drain fails a resident's withheld output, that request finishes, `shed_one` evicts another idle resident
// for a capacity waiter, and the drain's own resident walk then marks that same cell quiescing as well (counted twice)
// -- or, with the batch already full, the extra eviction alone pushes the count past the ceiling. The scripted shell
// below answers every effect at once against an in-memory ownership table, except the output gate's proof, which the
// test holds so the drain finds a write on the gate.

use cellobjects_logic::wake::{AlarmSnapshot, AlarmSource, PublicationId};
use cellobjects_logic::{
    on_event, pressure, AdoptedCell, CasOutcome, Channel, Config, Effect, Event, LeaseCasOutcome,
    LocalCell, NodeLeaseSpec, OwnerRecord, OwnershipOnEvict, ProofSource, RestoreOutcome, Route,
    State,
};
use std::collections::{BTreeMap, VecDeque};

const NOW_MS: u64 = 1_800_000_000_000;
const MONO_MS: u64 = 1_000;

fn config(max_releases: usize) -> Config {
    Config {
        max_resident: 2,
        max_activations: 4,
        max_evictions: 2,
        max_releases,
        max_outbound_websockets: 32,
        ownership_on_evict: OwnershipOnEvict::Sticky,
        require_node_lease: true,
        peer_protocol: 1,
        operation_deadline_ms: Some(15_000),
        owner_log_recovery_backoff_ms: 1_000,
        owner_log_recovery_attempts: 240,
        alarm_resident_ms: 2_000,
        idle_evict_ms: None,
        pressure: pressure::PressureConfig::from_limits(None, Some(0)),
    }
}

struct Shell {
    state: State,
    owners: BTreeMap<String, OwnerRecord>,
    etag: u64,
    held: Vec<Effect>,
    log: Vec<Effect>,
}

impl Shell {
    fn send(&mut self, event: Event) -> Vec<Effect> {
        let mut seen = Vec::new();
        let mut queue = VecDeque::from([event]);
        while let Some(event) = queue.pop_front() {
            for effect in on_event(&mut self.state, event) {
                if matches!(effect, Effect::AwaitDurable { .. }) {
                    self.held.push(effect.clone());
                } else if let Some(reply) = self.answer(&effect) {
                    queue.push_back(reply);
                }
                self.log.push(effect.clone());
                seen.push(effect);
            }
            self.state.validate().expect("state invariant");
        }
        seen
    }

    fn answer(&mut self, effect: &Effect) -> Option<Event> {
        self.etag += 1;
        let etag = self.etag.to_string();
        Some(match effect.clone() {
            Effect::ReadSelfNodeLease { op, .. } => Event::SelfNodeLeaseRead {
                op,
                now_ms: NOW_MS,
                now_mono_ms: MONO_MS,
                result: Ok(None),
            },
            Effect::CasNodeLease { op, .. } => Event::NodeLeaseCasCompleted {
                op,
                now_mono_ms: MONO_MS,
                result: Ok(LeaseCasOutcome::Applied { etag }),
                stamped_log_state: None,
            },
            Effect::ReadLocalCells => Event::LocalCellsRead {
                result: Ok(Vec::<LocalCell>::new()),
            },
            Effect::ReadCapacityPeers { op, .. } => Event::CapacityPeersRead {
                op,
                now_ms: NOW_MS,
                result: Ok(Vec::new()),
            },
            Effect::ReadOwner { op, cell } => Event::OwnerRead {
                op,
                now_ms: NOW_MS,
                result: Ok(self.owners.get(&cell).cloned()),
            },
            Effect::CasOwner {
                op, cell, epoch, ..
            } => {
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
                self.owners.insert(
                    cell,
                    OwnerRecord {
                        node: None,
                        epoch,
                        etag,
                    },
                );
                Event::OwnerReleased {
                    op,
                    result: Ok(CasOutcome::Applied),
                }
            }
            Effect::AdoptReleased {
                op, released_epoch, ..
            } => Event::SuccessorAdopted {
                op,
                result: Ok(AdoptedCell {
                    node: "n1".into(),
                    addr: "n1".into(),
                    epoch: released_epoch + 1,
                    peer_protocol: 1,
                }),
            },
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
                generation: 0,
                result: Ok(()),
            },
            Effect::Publish { op, .. } => Event::Published { op, result: Ok(()) },
            Effect::EnsureDurable { op, .. } => Event::DurabilityChecked { op, result: Ok(()) },
            Effect::StopRuntime { op, .. } => Event::RuntimeStopped { op },
            _ => return None,
        })
    }

    fn request(&mut self, request: u64, cell: &str) -> Vec<Effect> {
        // Each request a second later, so the cells' last uses differ.
        self.send(Event::RequestAt {
            request,
            cell: cell.into(),
            now_mono_ms: MONO_MS + request * 1_000,
        })
    }

    fn alarm(&mut self, cell: &str, covered: bool) {
        let alarm = AlarmSnapshot::committed(
            Some((NOW_MS + 3_600_000) as i64),
            AlarmSource {
                id: PublicationId {
                    epoch: self.owners[cell].epoch,
                    sequence: 1,
                },
                position: 1,
            },
        );
        self.send(Event::AlarmObserved {
            cell: cell.into(),
            alarm,
            covered,
            now_ms: NOW_MS,
            now_mono_ms: MONO_MS,
        });
    }
}

fn local(effects: &[Effect], request: u64) -> bool {
    effects
        .iter()
        .any(|effect| matches!(effect, Effect::Complete { request: r, result: Ok(Route::Local) } if *r == request))
}

/// `quiet` holds an uncovered alarm, so nothing evicts it for the waiter until the alarm is covered; `busy` holds a
/// write on the output gate. The drain fails `busy`'s output first (it served more requests), which finishes that
/// request; `shed_one` then evicts `quiet` for the waiter. The drain must count that eviction and never mark `quiet`
/// quiescing as well.
fn drain_with_a_waiter(max_releases: usize) -> usize {
    let mut shell = Shell {
        state: State::new("n0", config(max_releases)),
        owners: BTreeMap::new(),
        etag: 1,
        held: Vec::new(),
        log: Vec::new(),
    };
    shell.send(Event::StartNodeLease {
        now_ms: NOW_MS,
        now_mono_ms: MONO_MS,
        spec: NodeLeaseSpec {
            addr: "n0".into(),
            peer_protocol: 1,
            generation: "g1".into(),
            resume_generation: None,
            ttl_ms: 30_000,
        },
    });
    assert!(local(&shell.request(1, "quiet"), 1));
    shell.alarm("quiet", false);
    shell.send(Event::ActivityFinished { request: 1 });
    assert!(local(&shell.request(2, "busy"), 2));
    shell.send(Event::ActivityFinished { request: 2 });
    assert!(local(&shell.request(3, "busy"), 3));
    shell.send(Event::OutputAt {
        request: 3,
        channel: Channel::Response,
        position: Some(9),
        observed: None,
        epoch: None,
        now_mono_ms: MONO_MS,
    });
    shell.send(Event::ActivityFinished { request: 3 });
    // The node is full: a cold request waits for a slot, and nothing is evictable for it yet.
    shell.request(4, "waiter");
    assert_eq!(shell.state.waiting(), vec!["waiter".to_string()]);
    assert_eq!(shell.state.evicting(), 0);
    shell.alarm("quiet", true);
    shell.send(Event::ReleaseAll);
    // The gate's proof settles late; the drain finishes.
    for effect in std::mem::take(&mut shell.held) {
        if let Effect::AwaitDurable { op, position, .. } = effect {
            shell.send(Event::DurableReached {
                op,
                result: Ok(position),
                source: ProofSource::Fleet,
            });
        }
    }
    shell
        .log
        .iter()
        .filter(|effect| matches!(effect, Effect::EnsureDurable { .. }))
        .count()
}

#[test]
fn a_drain_counts_the_eviction_its_own_output_failure_starts() {
    // `validate` (run after every event) fails on upstream with "handoffs exceeds release ceiling" or "quiescing in
    // non-resident phase"; with the drain accounting every handoff stays within the bound.
    // 1: the eviction for the waiter must wait for room; 3: it fits, and the walk must not mark it quiescing too.
    for max_releases in [1, 2, 3] {
        let proofs = drain_with_a_waiter(max_releases);
        assert!(
            proofs >= 2,
            "max_releases {max_releases}: both residents were handed off ({proofs} proofs)"
        );
    }
}
