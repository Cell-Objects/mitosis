// Route renew. Apache-2.0, like the crate it tests.
//
// What these tests pin, in plain words. Node n0 (this core) forwards requests for cell "c" to its owner n1.
//   baseline  -- without a fleet sample, a route past its own deadline is looked up again (ReadOwner), as today.
//   renew     -- with a newer sample showing n1's lease live, the route is reused with no lookup.
//   dead      -- a sample that shows n1's lease expired renews nothing.
//   frozen    -- a sample that stops coming lets the renewal end at the expiry it showed (a frozen owner).
//   failed    -- a failed request to n1 (InvalidateRemote) removes the route AND n1's sampled lease: the next
//                request is looked up, and that new route is not renewed until a newer sample arrives.
//   moved     -- a sample naming n1 at another address renews nothing.
//   cap       -- however many samples arrive, a route is looked up again ROUTE_RENEW_MAX_MS past its deadline.
//   hint      -- every case keeps the state invariant (`validate`) after every event.

use cellobjects_logic::{
    on_event, pressure, CapacityPeer, Config, Effect, Event, LeaseCasOutcome, LocalCell,
    NodeLeaseRecord, NodeLeaseSpec, OwnerRecord, OwnershipOnEvict, Route, State, Timer,
};
use std::collections::VecDeque;

const NOW_MS: u64 = 1_800_000_000_000;
const MONO_MS: u64 = 1_000;
const TTL_MS: u64 = 30_000;
/// The owner lease n1 reports when this core reads it directly.
const LEASE_LEFT_MS: u64 = 20_000;
/// Mirrors ROUTE_RENEW_MAX_MS in lib.rs.
const CAP_MS: u64 = 600_000;

fn config() -> Config {
    Config {
        max_resident: 8,
        max_activations: 4,
        max_evictions: 2,
        max_releases: 2,
        max_outbound_websockets: 32,
        ownership_on_evict: OwnershipOnEvict::Release,
        require_node_lease: true,
        peer_protocol: 1,
        operation_deadline_ms: Some(15_000),
        owner_log_recovery_backoff_ms: 1_000,
        owner_log_recovery_attempts: 240,
        alarm_resident_ms: 3_600_000,
        idle_evict_ms: None,
        pressure: pressure::PressureConfig::from_limits(None, Some(0)),
    }
}

/// Wall time that moves with the monotonic clock, as on a healthy box.
fn wall(mono: u64) -> u64 {
    NOW_MS + (mono - MONO_MS)
}

fn peer(node: &str, addr: &str, expires_ms: u64) -> CapacityPeer {
    CapacityPeer {
        node: node.into(),
        addr: addr.into(),
        expires_ms,
        peer_protocol: 1,
        sampled_ms: 0,
        owned_cells: None,
        placement_weight: None,
        bucket_format: None,
        resident_cells: 0,
        host_websockets: 0,
        rss_bytes: 0,
        in_use_bytes: None,
        pressured: false,
        memory_headroom: None,
        restoring: 0,
        paced_handoff: false,
        rebalance_paused: false,
        draining: false,
    }
}

/// A shell that answers every effect at once: cell "c" is owned by n1 at epoch 5, and a direct read of n1's
/// lease shows it live for LEASE_LEFT_MS more.
struct Shell {
    state: State,
    mono: u64,
    next_request: u64,
    /// Armed timers; `at` fires n0's own lease renewals as time passes, as a live node does.
    timers: Vec<(Timer, u64)>,
}

impl Shell {
    fn new() -> Self {
        let mut shell = Self {
            state: State::new("n0", config()),
            mono: MONO_MS,
            next_request: 1,
            timers: Vec::new(),
        };
        let mono = shell.mono;
        shell.send(Event::StartNodeLease {
            now_ms: wall(mono),
            now_mono_ms: mono,
            spec: NodeLeaseSpec {
                addr: "n0".into(),
                peer_protocol: 1,
                generation: "g0".into(),
                resume_generation: None,
                ttl_ms: TTL_MS,
            },
        });
        assert!(shell.state.node_authoritative(), "n0 acquires its lease");
        shell
    }

    fn send(&mut self, event: Event) -> Vec<Effect> {
        let mut seen = Vec::new();
        let mut queue = VecDeque::from([event]);
        while let Some(event) = queue.pop_front() {
            for effect in on_event(&mut self.state, event) {
                self.state.validate().expect("state invariant");
                if let Some(reply) = self.answer(&effect) {
                    queue.push_back(reply);
                }
                seen.push(effect);
            }
            self.state.validate().expect("state invariant");
        }
        seen
    }

    fn answer(&mut self, effect: &Effect) -> Option<Event> {
        let mono = self.mono;
        Some(match effect.clone() {
            Effect::ScheduleTimer { timer, at_mono_ms } => {
                self.timers.push((timer, at_mono_ms));
                return None;
            }
            Effect::ReadLocalCells => Event::LocalCellsRead {
                result: Ok(Vec::<LocalCell>::new()),
            },
            Effect::ReadCapacityPeers { op, .. } => Event::CapacityPeersRead {
                op,
                now_ms: wall(mono),
                result: Ok(Vec::new()),
            },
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
                    etag: "lease-1".into(),
                }),
                stamped_log_state: None,
            },
            Effect::ReadOwner { op, .. } => Event::OwnerRead {
                op,
                now_ms: wall(mono),
                result: Ok(Some(OwnerRecord {
                    node: Some("n1".into()),
                    epoch: 5,
                    etag: "own-1".into(),
                })),
            },
            Effect::ReadNodeLease { op, owner, .. } => Event::NodeLeaseRead {
                op,
                now_ms: wall(mono),
                result: Ok(Some(NodeLeaseRecord {
                    node: owner,
                    addr: "n1".into(),
                    expires_ms: wall(mono) + LEASE_LEFT_MS,
                    peer_protocol: 1,
                    generation: "g1".into(),
                    log_state: None,
                    etag: "lease-n1".into(),
                })),
            },
            Effect::Complete { .. } => return None,
            other => panic!("unexpected effect {other:?}"),
        })
    }

    /// Move time to `mono`, firing n0's own lease renewals that fall due on the way (n0 stays alive).
    fn at(&mut self, mono: u64) {
        assert!(mono >= self.mono, "time moves forward");
        loop {
            let due = self
                .timers
                .iter()
                .enumerate()
                .filter(|(_, (timer, at))| {
                    matches!(timer, Timer::NodeLeaseRenew { .. }) && *at <= mono
                })
                .min_by_key(|(_, (_, at))| *at)
                .map(|(i, _)| i);
            let Some(i) = due else { break };
            let (timer, at) = self.timers.remove(i);
            self.mono = self.mono.max(at);
            let now = self.mono;
            self.send(Event::TimerFired {
                timer,
                now_ms: wall(now),
                now_mono_ms: now,
            });
        }
        self.mono = mono;
        assert!(self.state.node_authoritative(), "n0 keeps its own lease");
    }

    /// One request for cell "c" now. Returns whether the core looked the owner up (ReadOwner), and asserts that
    /// the request was routed to n1 either way.
    fn request(&mut self) -> bool {
        let request = self.next_request;
        self.next_request += 1;
        let mono = self.mono;
        let effects = self.send(Event::RequestAt {
            request,
            cell: "c".into(),
            now_mono_ms: mono,
        });
        assert!(
            effects.iter().any(|effect| matches!(
                effect,
                Effect::Complete { request: r, result: Ok(Route::Remote { node, addr, epoch: 5, .. }) }
                    if *r == request && node == "n1" && addr == "n1"
            )),
            "request {request} was not routed to n1: {effects:?}"
        );
        effects
            .iter()
            .any(|effect| matches!(effect, Effect::ReadOwner { .. }))
    }

    /// The shell read one fleet sample now, showing `peers`.
    fn sample(&mut self, peers: Vec<CapacityPeer>) {
        let mono = self.mono;
        self.send(Event::FleetLeasesSampled {
            issued_mono_ms: mono,
            received_ms: wall(mono),
            peers,
        });
    }

    fn renewals(&self) -> u64 {
        self.state
            .presence_snapshot()
            .activity
            .remote_route_renewals
    }

    /// A sample showing n1 at its usual address, live for `left_ms` more.
    fn sample_n1_live(&mut self, left_ms: u64) {
        let expires = wall(self.mono) + left_ms;
        self.sample(vec![peer("n0", "n0", expires), peer("n1", "n1", expires)]);
    }
}

/// The first request looks the owner up and leaves a route whose own deadline is MONO_MS + LEASE_LEFT_MS.
fn routed() -> Shell {
    let mut shell = Shell::new();
    assert!(shell.request(), "the first request reads the owner");
    assert!(
        !shell.request(),
        "a second request inside the deadline reuses the route"
    );
    assert_eq!(
        shell.renewals(),
        0,
        "reuse inside the route's own deadline is not a renewal"
    );
    shell
}

#[test]
fn baseline_without_a_sample_the_route_is_looked_up_again_after_its_deadline() {
    let mut shell = routed();
    shell.at(MONO_MS + LEASE_LEFT_MS + 1);
    assert!(
        shell.request(),
        "past its deadline, with no sample, the route is looked up again (as today)"
    );
    assert_eq!(shell.renewals(), 0, "nothing was renewed");
}

#[test]
fn renew_a_live_sample_keeps_the_route_past_its_deadline() {
    let mut shell = routed();
    shell.at(MONO_MS + LEASE_LEFT_MS - 1_000);
    shell.sample_n1_live(TTL_MS);
    shell.at(MONO_MS + LEASE_LEFT_MS + 5_000);
    assert!(!shell.request(), "the sample shows n1 live: no lookup");
    assert_eq!(
        shell.renewals(),
        1,
        "one request went out on a renewed route"
    );
}

#[test]
fn dead_a_sample_showing_the_owner_expired_renews_nothing() {
    let mut shell = routed();
    shell.at(MONO_MS + LEASE_LEFT_MS + 1);
    // n1's lease, as the sample shows it, ended a second ago.
    let expired = wall(shell.mono) - 1_000;
    shell.sample(vec![peer("n1", "n1", expired)]);
    assert!(
        shell.request(),
        "an expired lease in the sample: looked up again"
    );
}

#[test]
fn frozen_when_samples_stop_the_renewal_ends_at_the_expiry_last_shown() {
    let mut shell = routed();
    shell.at(MONO_MS + 10_000);
    shell.sample_n1_live(TTL_MS); // shows n1 live until MONO_MS + 10_000 + TTL_MS
    shell.at(MONO_MS + 10_000 + TTL_MS - 1);
    assert!(
        !shell.request(),
        "still inside the expiry the last sample showed"
    );
    shell.at(MONO_MS + 10_000 + TTL_MS + 1);
    assert!(
        shell.request(),
        "n1 stopped renewing (no newer sample): looked up again at that expiry"
    );
}

#[test]
fn failed_a_failed_request_drops_the_route_and_the_sampled_lease() {
    let mut shell = routed();
    shell.sample_n1_live(TTL_MS);
    shell.send(Event::InvalidateRemote {
        cell: "c".into(),
        node: "n1".into(),
        epoch: 5,
    });
    assert!(
        shell.request(),
        "after a failed request the route is looked up again, sample or not"
    );
    // The new route has its own deadline; past it, the dropped sample must not renew it.
    shell.at(shell.mono + LEASE_LEFT_MS + 1);
    assert!(
        shell.request(),
        "the failed node is not renewed until a newer sample shows it"
    );
    // A newer sample brings the renewal back.
    shell.sample_n1_live(TTL_MS);
    shell.at(shell.mono + LEASE_LEFT_MS + 1);
    assert!(!shell.request(), "a newer sample renews again");
}

#[test]
fn moved_a_sample_naming_another_address_renews_nothing() {
    let mut shell = routed();
    let expires = wall(shell.mono) + TTL_MS;
    shell.sample(vec![peer("n1", "n1-restarted-elsewhere", expires)]);
    shell.at(MONO_MS + LEASE_LEFT_MS + 1);
    assert!(shell.request(), "the address changed: looked up again");
}

#[test]
fn cap_samples_cannot_keep_a_route_past_the_cap() {
    let mut shell = routed();
    let deadline = MONO_MS + LEASE_LEFT_MS;
    // Fresh samples every 5 s, requests every 5 s, until just before the cap.
    let mut mono = MONO_MS;
    while mono + 5_000 < deadline + CAP_MS {
        mono += 5_000;
        shell.at(mono);
        shell.sample_n1_live(TTL_MS);
        assert!(!shell.request(), "renewed at mono {mono}");
    }
    shell.at(deadline + CAP_MS);
    shell.sample_n1_live(TTL_MS);
    assert!(
        shell.request(),
        "at the cap the route is looked up again despite a live sample"
    );
}
