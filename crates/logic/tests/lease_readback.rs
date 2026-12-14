// Bounded lease read-back. Apache-2.0, like the crate it tests.
//
// What these tests pin, in plain words:
//   - a renewal's read-back carries the authority still held, so the shell can bound it (cello 0089, upstream
//     #264); the initial acquisition's read stays unbounded;
//   - a bounded read-back that times out keeps the node's authority and retries; the bound never extends authority
//     (the fence still comes at the last landed write + TTL);
//   - a production self-fence (2026-12-01) replayed in the core: it survives when the read-back answers, fences when held;
//   - a review's case: a landed renewal whose read-back timed out is still recognised after the node's log stamp
//     changed (boot / drain);
//   - random schedules against a TRUTHFUL store model: never authoritative past the last landed write + TTL, and
//     never a NodeLeaseMismatch / NodeLeaseMissing self-fence (no foreign writer exists in the model).
#[path = "support/shell.rs"]
mod shell;

use cellobjects_logic::log_tier::LogState;
use cellobjects_logic::{
    CasGuard, Effect, Event, Failure, LeaseCasOutcome, NodeLeaseRecord, NodeLeaseSpec, Timer,
};
use shell::*;

/// The initial acquisition has no authority to bound by: its read stays unbounded (as cello).
#[test]
fn the_initial_acquisition_readback_is_unbounded() {
    let mut shell = Shell::new(4, |effect| {
        matches!(effect, Effect::ReadSelfNodeLease { .. })
    });
    shell.stamp = None;
    let effects = shell.send(Event::StartNodeLease {
        now_ms: wall(MONO_MS),
        now_mono_ms: MONO_MS,
        spec: NodeLeaseSpec {
            addr: "n0".into(),
            peer_protocol: 1,
            generation: "g1".into(),
            resume_generation: None,
            ttl_ms: TTL_MS,
        },
    });
    assert!(
        effects.iter().any(|effect| matches!(
            effect,
            Effect::ReadSelfNodeLease {
                authority_expires_ms: None,
                ..
            }
        )),
        "the acquisition reads its own record unbounded: {effects:?}"
    );
}

/// Upstream #264, the ambiguous arm (ported from cello): the read-back carries the prior record's expiry.
#[test]
fn an_ambiguous_renewal_readback_carries_the_authority_bound() {
    let mut shell = Shell::new(4, |_| false);
    shell.stamp = None;
    shell.start();
    shell.hold = is_lease_io;
    let at = shell.renew_timer_at();
    shell.fire_latest(at, |timer| matches!(timer, Timer::NodeLeaseRenew { .. }));
    let Effect::CasNodeLease { op, .. } =
        shell.take_held(|effect| matches!(effect, Effect::CasNodeLease { .. }))
    else {
        unreachable!()
    };
    let prior_expires = wall(MONO_MS) + TTL_MS;
    shell.at(at + 2_500);
    shell.send(Event::NodeLeaseCasCompleted {
        op,
        now_mono_ms: at + 2_500,
        result: Err(Failure::Ambiguous),
        stamped_log_state: None,
    });
    let bound = match shell.take_held(|effect| matches!(effect, Effect::ReadSelfNodeLease { .. })) {
        Effect::ReadSelfNodeLease {
            authority_expires_ms,
            ..
        } => authority_expires_ms,
        _ => unreachable!(),
    };
    assert_eq!(
        bound,
        Some(prior_expires),
        "the read-back carries the prior expiry"
    );
}

/// Upstream #264, the rejected arm (Cello tests only the ambiguous one).
#[test]
fn a_rejected_renewal_readback_carries_the_authority_bound() {
    let mut shell = Shell::new(4, |_| false);
    shell.stamp = None;
    shell.start();
    shell.hold = is_lease_io;
    let at = shell.renew_timer_at();
    shell.fire_latest(at, |timer| matches!(timer, Timer::NodeLeaseRenew { .. }));
    let Effect::CasNodeLease { op, .. } =
        shell.take_held(|effect| matches!(effect, Effect::CasNodeLease { .. }))
    else {
        unreachable!()
    };
    shell.send(Event::NodeLeaseCasCompleted {
        op,
        now_mono_ms: at + 100,
        result: Ok(LeaseCasOutcome::Rejected),
        stamped_log_state: None,
    });
    let bound = match shell.take_held(|effect| matches!(effect, Effect::ReadSelfNodeLease { .. })) {
        Effect::ReadSelfNodeLease {
            authority_expires_ms,
            ..
        } => authority_expires_ms,
        _ => unreachable!(),
    };
    assert_eq!(bound, Some(wall(MONO_MS) + TTL_MS));
}

/// What the shell answers when its bound fires (Err(Definite)): the node keeps its authority, retries before its
/// expiry, and a store that recovers renews it.
#[test]
fn a_timed_out_readback_keeps_authority_and_retries_in_time() {
    let mut shell = Shell::new(4, |_| false);
    shell.stamp = None;
    shell.start();
    let fence_at = shell.fence_timer_at();
    shell.hold = is_lease_io;
    let at = shell.renew_timer_at();
    shell.fire_latest(at, |timer| matches!(timer, Timer::NodeLeaseRenew { .. }));
    let Effect::CasNodeLease { op, .. } =
        shell.take_held(|effect| matches!(effect, Effect::CasNodeLease { .. }))
    else {
        unreachable!()
    };
    shell.at(at + 2_500);
    shell.send(Event::NodeLeaseCasCompleted {
        op,
        now_mono_ms: at + 2_500,
        result: Err(Failure::Ambiguous),
        stamped_log_state: None,
    });
    let Effect::ReadSelfNodeLease { op, .. } =
        shell.take_held(|effect| matches!(effect, Effect::ReadSelfNodeLease { .. }))
    else {
        unreachable!()
    };
    // The bound fired 2.5 s later.
    let t = at + 5_000;
    shell.at(t);
    shell.send(Event::SelfNodeLeaseRead {
        op,
        now_ms: wall(t),
        now_mono_ms: t,
        result: Err(Failure::Definite),
    });
    assert!(
        shell.state.node_authoritative(),
        "a timed-out read-back keeps the authority still held"
    );
    assert!(!shell.halted());
    let retry = shell.renew_timer_at();
    assert!(
        retry > t && retry < fence_at,
        "the retry comes before the expiry ({t} < {retry} < {fence_at})"
    );
    // The store recovered: the retry lands.
    shell.hold = |_| false;
    shell.fire_latest(retry, |timer| matches!(timer, Timer::NodeLeaseRenew { .. }));
    assert!(shell.state.node_authoritative());
    assert!(
        shell.fence_timer_at() > fence_at,
        "a landed retry moves the fence"
    );
    // The old fence timer is stale now.
    shell.at(fence_at);
    let stale = shell
        .timers
        .iter()
        .find(|(timer, _)| matches!(timer, Timer::NodeLeaseFence { .. }))
        .map(|(timer, _)| timer.clone())
        .unwrap();
    shell.send(Event::TimerFired {
        timer: stale,
        now_ms: wall(fence_at),
        now_mono_ms: fence_at,
    });
    assert!(!shell.halted(), "a superseded fence timer does nothing");
}

/// Safety: the bound can only make the node retry sooner, never extend its authority. With the store down
/// (every write ambiguous, every read-back timing out) the node still fences at its last landed write + TTL.
#[test]
fn bounded_readbacks_never_extend_authority() {
    let mut shell = Shell::new(4, |_| false);
    shell.stamp = None;
    shell.start();
    let fence_at = shell.fence_timer_at();
    assert_eq!(
        fence_at,
        MONO_MS + TTL_MS,
        "the fence sits at the landed write's start + TTL"
    );
    shell.hold = is_lease_io;
    let mut attempts = 0;
    loop {
        let renew = shell
            .timers
            .iter()
            .rev()
            .find(|(timer, _)| matches!(timer, Timer::NodeLeaseRenew { .. }))
            .map(|(_, at)| *at)
            .filter(|at| *at >= shell.mono && *at < fence_at);
        let Some(at) = renew else { break };
        shell.fire_latest(at, |timer| matches!(timer, Timer::NodeLeaseRenew { .. }));
        let Effect::CasNodeLease { op, .. } =
            shell.take_held(|effect| matches!(effect, Effect::CasNodeLease { .. }))
        else {
            unreachable!()
        };
        let t = (at + 2_500).min(fence_at - 1);
        shell.at(t);
        shell.send(Event::NodeLeaseCasCompleted {
            op,
            now_mono_ms: t,
            result: Err(Failure::Ambiguous),
            stamped_log_state: None,
        });
        let Effect::ReadSelfNodeLease { op, .. } =
            shell.take_held(|effect| matches!(effect, Effect::ReadSelfNodeLease { .. }))
        else {
            unreachable!()
        };
        let t = (t + 2_500).min(fence_at - 1);
        shell.at(t);
        shell.send(Event::SelfNodeLeaseRead {
            op,
            now_ms: wall(t),
            now_mono_ms: t,
            result: Err(Failure::Definite),
        });
        attempts += 1;
        assert!(attempts < 50, "retries are paced, not a spin");
    }
    assert!(
        attempts >= 2,
        "the node kept trying while it held authority ({attempts} attempts)"
    );
    assert!(!shell.halted(), "no fence before the expiry");
    shell.fire_latest(fence_at, |timer| {
        matches!(timer, Timer::NodeLeaseFence { .. })
    });
    assert!(
        shell.halted(),
        "the fence still fires at the last landed write + TTL"
    );
    assert!(!shell.state.node_authoritative());
}

/// A production self-fence (2026-12-01, the second of two nodes), replayed in the core:
/// renew ambiguous -> read-back shows the prior (not landed yet) -> retry REJECTED (its own late write landed)
/// -> read-back #2 held by the store. `held_forever` = upstream (nothing bounds it: the fence fires at authority
/// end); otherwise the shell's bound answers Err(Definite) and the next read-back finds the node's own late
/// record and adopts it (the #482 "zombie" arm), so the node survives.
fn replay_12_01(held_forever: bool) -> Shell {
    let mut shell = Shell::new(4, |_| false);
    shell.stamp = None;
    shell.start();
    let fence_at = shell.fence_timer_at();
    shell.hold = is_lease_io;
    // 1. Renewal at +10 s: ambiguous after 2.5 s. Its body may land later.
    let at = shell.renew_timer_at();
    shell.fire_latest(at, |timer| matches!(timer, Timer::NodeLeaseRenew { .. }));
    let Effect::CasNodeLease {
        op,
        record: late_write,
        ..
    } = shell.take_held(|effect| matches!(effect, Effect::CasNodeLease { .. }))
    else {
        unreachable!()
    };
    let t = at + 2_500;
    shell.at(t);
    shell.send(Event::NodeLeaseCasCompleted {
        op,
        now_mono_ms: t,
        result: Err(Failure::Ambiguous),
        stamped_log_state: None,
    });
    // 2. Read-back: the store still shows the prior record (the write has not landed yet).
    let Effect::ReadSelfNodeLease { op, .. } =
        shell.take_held(|effect| matches!(effect, Effect::ReadSelfNodeLease { .. }))
    else {
        unreachable!()
    };
    let prior = NodeLeaseRecord {
        node: "n0".into(),
        addr: "n0".into(),
        expires_ms: wall(MONO_MS) + TTL_MS,
        peer_protocol: 1,
        generation: "g1".into(),
        log_state: None,
        etag: "prior".into(),
    };
    let t = t + 100;
    shell.at(t);
    shell.send(Event::SelfNodeLeaseRead {
        op,
        now_ms: wall(t),
        now_mono_ms: t,
        result: Ok(Some(prior)),
    });
    assert!(shell.state.node_authoritative());
    // 3. The retry is rejected: the first write landed meanwhile and moved the ETag.
    let retry = shell.renew_timer_at();
    shell.fire_latest(retry, |timer| matches!(timer, Timer::NodeLeaseRenew { .. }));
    let Effect::CasNodeLease { op, .. } =
        shell.take_held(|effect| matches!(effect, Effect::CasNodeLease { .. }))
    else {
        unreachable!()
    };
    let t = retry + 300;
    shell.at(t);
    shell.send(Event::NodeLeaseCasCompleted {
        op,
        now_mono_ms: t,
        result: Ok(LeaseCasOutcome::Rejected),
        stamped_log_state: None,
    });
    // 4. Read-back #2 is held by the store.
    let read2 = shell.take_held(|effect| matches!(effect, Effect::ReadSelfNodeLease { .. }));
    if held_forever {
        // Upstream: nothing answers it before the fence.
        shell.fire_latest(fence_at, |timer| {
            matches!(timer, Timer::NodeLeaseFence { .. })
        });
        return shell;
    }
    let Effect::ReadSelfNodeLease {
        op,
        authority_expires_ms: Some(expires_ms),
    } = read2
    else {
        panic!("read-back #2 must carry its bound: {read2:?}")
    };
    // The shell's bound: half the remaining authority, 250 ms .. 2.5 s.
    let bound = ((expires_ms - wall(t)) / 2).clamp(250, 2_500);
    let t = t + bound;
    shell.at(t);
    shell.send(Event::SelfNodeLeaseRead {
        op,
        now_ms: wall(t),
        now_mono_ms: t,
        result: Err(Failure::Definite),
    });
    assert!(
        shell.state.node_authoritative(),
        "the timed-out read-back keeps authority"
    );
    // 5. The next retry is rejected again (stale ETag); its read-back answers with the node's own late record.
    let retry = shell.renew_timer_at();
    assert!(retry < fence_at, "there is time for another try");
    shell.fire_latest(retry, |timer| matches!(timer, Timer::NodeLeaseRenew { .. }));
    let Effect::CasNodeLease { op, .. } =
        shell.take_held(|effect| matches!(effect, Effect::CasNodeLease { .. }))
    else {
        unreachable!()
    };
    let t = retry + 200;
    shell.at(t);
    shell.send(Event::NodeLeaseCasCompleted {
        op,
        now_mono_ms: t,
        result: Ok(LeaseCasOutcome::Rejected),
        stamped_log_state: None,
    });
    let Effect::ReadSelfNodeLease { op, .. } =
        shell.take_held(|effect| matches!(effect, Effect::ReadSelfNodeLease { .. }))
    else {
        unreachable!()
    };
    let mut landed = late_write;
    landed.etag = "late".into();
    let t = t + 150;
    shell.at(t);
    shell.hold = |_| false;
    shell.send(Event::SelfNodeLeaseRead {
        op,
        now_ms: wall(t),
        now_mono_ms: t,
        result: Ok(Some(landed)),
    });
    // Whatever the adoption scheduled, run the lease up to and past the old fence time.
    for _ in 0..4 {
        let renew = shell
            .timers
            .iter()
            .rev()
            .find(|(timer, _)| matches!(timer, Timer::NodeLeaseRenew { .. }))
            .map(|(_, at)| *at)
            .unwrap();
        if renew > fence_at + TTL_MS {
            break;
        }
        let renew = renew.max(shell.mono);
        shell.fire_latest(renew, |timer| matches!(timer, Timer::NodeLeaseRenew { .. }));
    }
    if shell.mono < fence_at {
        shell.at(fence_at);
    }
    let stale = shell
        .timers
        .iter()
        .find(|(timer, _)| matches!(timer, Timer::NodeLeaseFence { .. }))
        .map(|(timer, _)| timer.clone())
        .unwrap();
    let now = shell.mono;
    shell.send(Event::TimerFired {
        timer: stale,
        now_ms: wall(now),
        now_mono_ms: now,
    });
    shell
}

#[test]
fn the_12_01_fence_is_prevented_when_the_readback_is_bounded() {
    let shell = replay_12_01(false);
    assert!(
        !shell.halted(),
        "the bounded read-back lets the node adopt its own late write and survive"
    );
    assert!(shell.state.node_authoritative());
}

#[test]
fn the_12_01_fence_happens_when_the_readback_is_held() {
    let shell = replay_12_01(true);
    assert!(
        shell.halted(),
        "a read-back held to the expiry fences the node (upstream's behaviour)"
    );
}

/// A review's failing case, ported: attempt 1 is ambiguous but its body (log stamp Open) lands; its
/// read-back is slow. Unbounded (the old shell) it answers in 4 s and recognises the landed body; bounded it times
/// out at 2.5 s, a drain seals the log and nudges the lease, attempt 2 (stamp Sealed) is rejected (attempt 1 moved
/// the ETag), and its read-back finds attempt 1's landed body. Before this change that body was dropped and the
/// zombie arm, comparing against attempt 2's stamp, fenced the node (NodeLeaseMismatch) with ~15 s of authority left.
fn slow_landing_case(bounded: bool) -> Shell {
    let mut shell = Shell::new(4, |_| false);
    shell.start();
    shell.hold = is_lease_io;
    let at = shell.renew_timer_at();
    shell.fire_latest(at, |timer| matches!(timer, Timer::NodeLeaseRenew { .. }));
    let Effect::CasNodeLease {
        op,
        record: desired1,
        ..
    } = shell.take_held(|effect| matches!(effect, Effect::CasNodeLease { .. }))
    else {
        unreachable!()
    };
    let t = at + 2_500;
    shell.at(t);
    shell.send(Event::NodeLeaseCasCompleted {
        op,
        now_mono_ms: t,
        result: Err(Failure::Ambiguous),
        stamped_log_state: Some(LogState::Open),
    });
    let Effect::ReadSelfNodeLease { op: read1, .. } =
        shell.take_held(|effect| matches!(effect, Effect::ReadSelfNodeLease { .. }))
    else {
        unreachable!()
    };
    let mut landed = desired1.clone();
    landed.log_state = Some(LogState::Open);
    landed.etag = "landed-late".into();
    if !bounded {
        let t = t + 4_000;
        shell.at(t);
        shell.send(Event::SelfNodeLeaseRead {
            op: read1,
            now_ms: wall(t),
            now_mono_ms: t,
            result: Ok(Some(landed)),
        });
        return shell;
    }
    let t = t + 2_500;
    shell.at(t);
    shell.send(Event::SelfNodeLeaseRead {
        op: read1,
        now_ms: wall(t),
        now_mono_ms: t,
        result: Err(Failure::Definite),
    });
    assert!(shell.state.node_authoritative());
    shell.send(Event::NudgeNodeLease {
        now_ms: wall(t),
        now_mono_ms: t,
    });
    let Effect::CasNodeLease { op, .. } =
        shell.take_held(|effect| matches!(effect, Effect::CasNodeLease { .. }))
    else {
        panic!("the nudge renews at once")
    };
    let t = t + 200;
    shell.at(t);
    shell.send(Event::NodeLeaseCasCompleted {
        op,
        now_mono_ms: t,
        result: Ok(LeaseCasOutcome::Rejected),
        stamped_log_state: Some(LogState::Sealed),
    });
    let Effect::ReadSelfNodeLease { op: read2, .. } =
        shell.take_held(|effect| matches!(effect, Effect::ReadSelfNodeLease { .. }))
    else {
        unreachable!()
    };
    let t = t + 150;
    shell.at(t);
    shell.send(Event::SelfNodeLeaseRead {
        op: read2,
        now_ms: wall(t),
        now_mono_ms: t,
        result: Ok(Some(landed)),
    });
    shell
}

#[test]
fn a_slow_readback_of_a_landed_renewal_survives_a_log_stamp_change() {
    let slow = slow_landing_case(false);
    assert!(
        !slow.halted(),
        "control: a 4 s read-back recognises the node's own landed write"
    );
    let bounded = slow_landing_case(true);
    let halt = bounded
        .log
        .iter()
        .find(|effect| matches!(effect, Effect::Halt { .. }));
    assert!(
        halt.is_none(),
        "the bounded read-back turned the node's own landed renewal into a self-fence: {halt:?}"
    );
    assert!(
        bounded.state.node_authoritative(),
        "the node adopted its own landed renewal"
    );
}

// ===================================================================================================== fuzz

/// One store: the node's lease object as the bucket holds it.
#[derive(Clone)]
struct Store {
    record: Option<NodeLeaseRecord>,
    next_etag: u64,
}

impl Store {
    fn write(&mut self, mut body: NodeLeaseRecord) {
        self.next_etag += 1;
        body.etag = format!("s{}", self.next_etag);
        self.record = Some(body);
    }
    fn guard_holds(&self, guard: &CasGuard) -> bool {
        match (guard, &self.record) {
            (CasGuard::Absent, None) => true,
            (CasGuard::Match(etag), Some(record)) => *etag == record.etag,
            _ => false,
        }
    }
}

/// Random schedules against a truthful store: a write either lands now, lands later (if its guard still holds then)
/// or never lands; a rejection happens only when the guard really fails; a read-back returns what the store holds,
/// or times out at the bound the shell would use. The node's log stamp flips between Open and Sealed with a lease
/// nudge (boot / drain). Invariants: (1) the core invariant after every event; (2) never authoritative at or past the
/// newest landed write's start + TTL; (3) never a NodeLeaseMismatch / NodeLeaseMissing halt -- no foreign writer
/// exists here, so either is a false self-fence (the review's class).
#[test]
fn random_store_schedules_never_extend_authority_or_self_fence() {
    let seeds: u64 = std::env::var("LEASE_FUZZ_SEEDS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(300);
    let (mut readbacks, mut timeouts, mut late_landings, mut stamp_flips, mut expired) =
        (0usize, 0usize, 0usize, 0usize, 0usize);
    for seed in 1..=seeds {
        let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
        let mut shell = Shell::new(4, is_lease_io);
        let mut store = Store {
            record: None,
            next_etag: 0,
        };
        let mut stamp = LogState::Open;
        // acquisition
        shell.send(Event::StartNodeLease {
            now_ms: wall(MONO_MS),
            now_mono_ms: MONO_MS,
            spec: NodeLeaseSpec {
                addr: "n0".into(),
                peer_protocol: 1,
                generation: "g1".into(),
                resume_generation: None,
                ttl_ms: TTL_MS,
            },
        });
        let Effect::ReadSelfNodeLease { op, .. } =
            shell.take_held(|e| matches!(e, Effect::ReadSelfNodeLease { .. }))
        else {
            unreachable!()
        };
        shell.send(Event::SelfNodeLeaseRead {
            op,
            now_ms: wall(MONO_MS),
            now_mono_ms: MONO_MS,
            result: Ok(None),
        });
        let Effect::CasNodeLease { op, record, .. } =
            shell.take_held(|e| matches!(e, Effect::CasNodeLease { .. }))
        else {
            unreachable!()
        };
        let mut body = record.clone();
        body.log_state = Some(stamp);
        store.write(body);
        let etag = store.record.as_ref().unwrap().etag.clone();
        shell.send(Event::NodeLeaseCasCompleted {
            op,
            now_mono_ms: MONO_MS,
            result: Ok(LeaseCasOutcome::Applied { etag }),
            stamped_log_state: Some(stamp),
        });
        assert!(shell.state.node_authoritative());
        let mut landed_anchor = MONO_MS;
        // (land at, guard, body, attempt start)
        let mut late: Vec<(u64, CasGuard, NodeLeaseRecord, u64)> = Vec::new();
        for step in 0..800 {
            if shell.halted() {
                break;
            }
            // late landings due now
            let now0 = shell.mono;
            late.retain(|(at, guard, body, start)| {
                if *at <= now0 {
                    if store.guard_holds(guard) {
                        store.write(body.clone());
                        landed_anchor = landed_anchor.max(*start);
                        late_landings += 1;
                    }
                    false
                } else {
                    true
                }
            });
            // (2)
            if shell.state.node_authoritative() {
                assert!(
                    shell.core_mono < landed_anchor + TTL_MS,
                    "seed {seed} step {step}: authoritative at {} past {} + TTL",
                    shell.core_mono,
                    landed_anchor
                );
            }
            // the node's log stamp flips now and then; the shell nudges the lease
            if rng.below(25) == 0 {
                stamp = if stamp == LogState::Open {
                    LogState::Sealed
                } else {
                    LogState::Open
                };
                stamp_flips += 1;
                let now = shell.mono;
                shell.send(Event::NudgeNodeLease {
                    now_ms: wall(now),
                    now_mono_ms: now,
                });
            }
            // renewals on time
            let renew = shell.renew_timer_at();
            if renew <= shell.mono + 3_000 {
                let at = renew.max(shell.mono);
                shell.fire_latest(at, |t| matches!(t, Timer::NodeLeaseRenew { .. }));
            }
            if let Some(index) = shell
                .held
                .iter()
                .position(|e| matches!(e, Effect::CasNodeLease { .. }))
            {
                let Effect::CasNodeLease {
                    op,
                    guard,
                    record,
                    authority_expires_ms,
                } = shell.held.remove(index)
                else {
                    unreachable!()
                };
                let start = shell.cas_start(op).unwrap();
                let bound = authority_expires_ms
                    .map(|e| (e.saturating_sub(wall(shell.mono)) / 2).clamp(250, 2_500))
                    .unwrap_or(2_500);
                let mut body = record.clone();
                body.log_state = Some(stamp);
                let roll = rng.below(10);
                let (result, now) = if !store.guard_holds(&guard) {
                    (Ok(LeaseCasOutcome::Rejected), shell.mono + rng.below(300))
                } else if roll < 6 {
                    store.write(body);
                    landed_anchor = landed_anchor.max(start);
                    let etag = store.record.as_ref().unwrap().etag.clone();
                    (
                        Ok(LeaseCasOutcome::Applied { etag }),
                        shell.mono + rng.below(bound),
                    )
                } else if roll < 7 {
                    store.write(body);
                    landed_anchor = landed_anchor.max(start);
                    (Err(Failure::Ambiguous), shell.mono + bound)
                } else if roll < 9 {
                    late.push((
                        shell.mono + 1_000 + rng.below(8_000),
                        guard.clone(),
                        body,
                        start,
                    ));
                    (Err(Failure::Ambiguous), shell.mono + bound)
                } else {
                    (Err(Failure::Ambiguous), shell.mono + bound)
                };
                shell.at(now);
                if std::env::var("LEASE_FUZZ_TRACE").is_ok_and(|s| s == seed.to_string())
                    && step
                        >= std::env::var("LEASE_FUZZ_FROM")
                            .ok()
                            .and_then(|v| v.parse().ok())
                            .unwrap_or(0)
                {
                    eprintln!("   CAS op {op} guard {guard:?} start {start} -> {result:?} at {now} (desired exp+{})", record.expires_ms.saturating_sub(NOW_MS));
                }
                shell.send(Event::NodeLeaseCasCompleted {
                    op,
                    now_mono_ms: now,
                    result,
                    stamped_log_state: Some(stamp),
                });
            } else if let Some(index) = shell
                .held
                .iter()
                .position(|e| matches!(e, Effect::ReadSelfNodeLease { .. }))
            {
                let Effect::ReadSelfNodeLease {
                    op,
                    authority_expires_ms,
                } = shell.held.remove(index)
                else {
                    unreachable!()
                };
                readbacks += 1;
                let bound = authority_expires_ms
                    .map(|e| (e.saturating_sub(wall(shell.mono)) / 2).clamp(250, 2_500));
                let (result, now) = match bound {
                    Some(bound) if rng.below(10) < 3 => {
                        timeouts += 1;
                        (Err(Failure::Definite), shell.mono + bound)
                    }
                    Some(bound) => (Ok(store.record.clone()), shell.mono + rng.below(bound)),
                    None => (Ok(store.record.clone()), shell.mono + rng.below(1_000)),
                };
                shell.at(now);
                if std::env::var("LEASE_FUZZ_TRACE").is_ok_and(|s| s == seed.to_string())
                    && step
                        >= std::env::var("LEASE_FUZZ_FROM")
                            .ok()
                            .and_then(|v| v.parse().ok())
                            .unwrap_or(0)
                {
                    eprintln!(
                        "   READ op {op} bound {authority_expires_ms:?} -> {:?} at {now}",
                        result.as_ref().map(|r| r.as_ref().map(|r| (
                            r.etag.clone(),
                            r.expires_ms.saturating_sub(NOW_MS),
                            r.log_state
                        )))
                    );
                }
                shell.send(Event::SelfNodeLeaseRead {
                    op,
                    now_ms: wall(now),
                    now_mono_ms: now,
                    result,
                });
            } else {
                let dt = [0, 100, 1_000, 3_000, 8_000][rng.below(5) as usize];
                let now = shell.mono + dt;
                shell.at(now);
                // move the core's clock (a request-free tick: the fence timer if due)
                let fence = shell.fence_timer_at();
                if fence <= now {
                    shell.fire_latest(now, |t| matches!(t, Timer::NodeLeaseFence { .. }));
                }
            }
            if std::env::var("LEASE_FUZZ_TRACE").is_ok_and(|s| s == seed.to_string())
                && step
                    >= std::env::var("LEASE_FUZZ_FROM")
                        .ok()
                        .and_then(|v| v.parse().ok())
                        .unwrap_or(0)
            {
                let s = store.record.as_ref().map(|r| {
                    format!(
                        "{}@{} exp+{} {:?}",
                        r.etag,
                        r.generation,
                        r.expires_ms.saturating_sub(NOW_MS),
                        r.log_state
                    )
                });
                eprintln!(
                    "step {step} t={} store={s:?} stamp={stamp:?} late={}",
                    shell.mono,
                    late.len()
                );
            }
            // (3)
            if let Some(Effect::Halt { reason, .. }) =
                shell.log.iter().find(|e| matches!(e, Effect::Halt { .. }))
            {
                let text = format!("{reason:?}");
                assert!(
                    !text.contains("Mismatch") && !text.contains("Missing"),
                    "seed {seed} step {step}: a false self-fence ({text}) -- no foreign writer exists in this model"
                );
            }
        }
        if shell.halted() {
            expired += 1;
        }
    }
    eprintln!("lease fuzz: {seeds} seeds, {readbacks} read-backs ({timeouts} timed out), {late_landings} late landings, {stamp_flips} stamp flips, {expired} runs ended by an expiry fence");
    assert!(
        timeouts > 0 && late_landings > 0 && stamp_flips > 0,
        "the schedules reached the paths under test"
    );
}
