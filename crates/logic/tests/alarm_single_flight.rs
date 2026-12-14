// Alarm single flight. Apache-2.0, like the crate it tests.
//
// What these tests pin, in plain words:
//   - an alarm whose handler outlives the operation deadline is never fired a second time beside the running copy,
//     however many deadlines pass (upstream #256, Cello #328); its own answer settles it;
//   - a runtime reset settles a running handler as failed AND tells the shell to stop that copy (Cello 0028, plus
//     the abort a review found missing), so a re-activated cell never runs a second copy beside one nobody stopped;
//   - a firing the shell answers late (the shell's own backstop answers within the handler budget + 2 deadlines,
//     cellobjects/actor.rs) still lets a drain hand the cell off;
//   - random schedules: never a second copy of a cell's alarm while an earlier copy is running and was not told to
//     stop; the core invariant after every event; every drain completes once the shell answers.
#[path = "support/shell.rs"]
mod shell;

use cellobjects_logic::wake::AlarmSnapshot;
use cellobjects_logic::{Channel, Effect, Event, Failure, Timer};
use shell::*;
use std::collections::BTreeMap;

/// Fire every OperationDeadline / CellAlarm timer due by `at` (and forget them), as the shell's timer wheel would.
fn fire_due_watch_timers(shell: &mut Shell, at: u64) {
    let due: Vec<Timer> = shell
        .timers
        .iter()
        .filter(|(timer, when)| {
            *when <= at
                && matches!(
                    timer,
                    Timer::OperationDeadline { .. } | Timer::CellAlarm { .. }
                )
        })
        .map(|(timer, _)| timer.clone())
        .collect();
    shell.timers.retain(|(timer, when)| {
        !(*when <= at
            && matches!(
                timer,
                Timer::OperationDeadline { .. } | Timer::CellAlarm { .. }
            ))
    });
    for timer in due {
        shell.send(Event::TimerFired {
            timer,
            now_ms: wall(at),
            now_mono_ms: at,
        });
    }
}

fn fire_alarm_ops(shell: &Shell, cell: &str) -> Vec<u64> {
    shell
        .log
        .iter()
        .filter_map(|effect| match effect {
            Effect::FireAlarm { op, cell: c, .. } if c == cell => Some(*op),
            _ => None,
        })
        .collect()
}

fn aborted(shell: &Shell, op: u64) -> bool {
    shell
        .log
        .iter()
        .any(|effect| matches!(effect, Effect::AbortAlarm { op: o, .. } if *o == op))
}

/// A request on `cell` writes; its durability proof fails, which resets the cell's runtime. Returns the effects
/// of the failed proof.
fn reset_by_failed_proof(shell: &mut Shell, cell: &str, epoch: u64, request: u64) -> Vec<Effect> {
    let mono = shell.mono;
    shell.send(Event::RequestAt {
        request,
        cell: cell.into(),
        now_mono_ms: mono,
    });
    shell.send(Event::OutputAt {
        request,
        channel: Channel::Response,
        position: Some(5),
        observed: None,
        epoch: Some(epoch),
        now_mono_ms: mono,
    });
    let Effect::AwaitDurable { op: proof, .. } =
        shell.take_held(|effect| matches!(effect, Effect::AwaitDurable { .. }))
    else {
        unreachable!()
    };
    let effects = shell.send(Event::DurableReached {
        op: proof,
        result: Err(Failure::Ambiguous),
        source: cellobjects_logic::ProofSource::Bucket,
    });
    shell.send(Event::ActivityFinished { request });
    effects
}

#[test]
fn deadline_expiries_never_fire_a_second_copy() {
    let mut shell = Shell::new(4, hold_alarm_io);
    shell.start();
    let (op, cell, epoch) = fire_due_alarm(&mut shell, "a");
    let started = shell.mono;
    // Ten deadlines (150 s) pass with the handler still running; fire every timer that comes due.
    for k in 1..=10u64 {
        let at = started + k * DEADLINE_MS + 1;
        advance_with_renewals(&mut shell, at);
        let due: Vec<Timer> = shell
            .timers
            .iter()
            .filter(|(timer, when)| {
                *when <= at
                    && matches!(
                        timer,
                        Timer::OperationDeadline { .. } | Timer::CellAlarm { .. }
                    )
            })
            .map(|(timer, _)| timer.clone())
            .collect();
        for timer in due {
            shell.send(Event::TimerFired {
                timer,
                now_ms: wall(at),
                now_mono_ms: at,
            });
        }
        assert_eq!(
            shell.fire_alarms(),
            1,
            "deadline {k}: still exactly one copy"
        );
        // The renewed watch sits one full deadline after this expiry (not at once: that would spin).
        let renewed = shell
            .timers
            .iter()
            .rev()
            .find(|(timer, _)| matches!(timer, Timer::OperationDeadline { op: o } if *o == op))
            .map(|(_, when)| *when)
            .unwrap();
        assert!(
            renewed >= at + DEADLINE_MS,
            "deadline {k}: the watch is renewed a full deadline later ({renewed} vs {at} + {DEADLINE_MS})"
        );
    }
    assert!(
        shell.timers.iter().any(
            |(timer, when)| matches!(timer, Timer::OperationDeadline { op: o } if *o == op)
                && *when > started + 10 * DEADLINE_MS
        ),
        "the watch is renewed after every expiry"
    );
    // The copy answers (ok, nothing written): settled, no second copy.
    shell.hold = |_| false;
    let now = shell.mono + 5;
    shell.at(now);
    let settled = shell.send(Event::AlarmFinished {
        op,
        cell,
        epoch,
        now_ms: wall(now),
        now_mono_ms: now,
        result: Ok((AlarmSnapshot::without_wake(None), true, None)),
    });
    assert!(!settled
        .iter()
        .any(|effect| matches!(effect, Effect::FireAlarm { .. })));
    assert_eq!(shell.fire_alarms(), 1);
}

/// A long handler that FAILS after several deadlines retries exactly once (at-least-once kept, no pile-up).
#[test]
fn a_long_failed_handler_retries_once() {
    let mut shell = Shell::new(4, hold_alarm_io);
    shell.start();
    let (op, cell, epoch) = fire_due_alarm(&mut shell, "a");
    let started = shell.mono;
    for k in 1..=3u64 {
        let at = started + k * DEADLINE_MS + 1;
        advance_with_renewals(&mut shell, at);
        let deadline = shell
            .timers
            .iter()
            .rev()
            .find(|(timer, _)| matches!(timer, Timer::OperationDeadline { op: o } if *o == op))
            .map(|(timer, _)| timer.clone())
            .unwrap();
        shell.send(Event::TimerFired {
            timer: deadline,
            now_ms: wall(at),
            now_mono_ms: at,
        });
    }
    assert_eq!(shell.fire_alarms(), 1);
    let now = shell.mono + 10;
    shell.at(now);
    shell.send(Event::AlarmFinished {
        op,
        cell,
        epoch,
        now_ms: wall(now),
        now_mono_ms: now,
        result: Err(Failure::Definite),
    });
    let (retry_timer, retry_at) = shell
        .timers
        .iter()
        .rev()
        .find(|(timer, _)| matches!(timer, Timer::CellAlarm { .. }))
        .cloned()
        .expect("a failed handler re-arms");
    assert!(
        retry_at >= now && retry_at <= now + 1_000,
        "retried promptly ({retry_at} vs {now})"
    );
    shell.at(retry_at);
    shell.send(Event::TimerFired {
        timer: retry_timer,
        now_ms: wall(retry_at),
        now_mono_ms: retry_at,
    });
    assert_eq!(shell.fire_alarms(), 2, "exactly one retry");
}

/// A deadline that fires for an op already answered does nothing (stale deadline).
#[test]
fn a_stale_deadline_after_the_answer_is_a_no_op() {
    let mut shell = Shell::new(4, hold_alarm_io);
    shell.start();
    let (op, cell, epoch) = fire_due_alarm(&mut shell, "a");
    let deadline = shell
        .timers
        .iter()
        .rev()
        .find(|(timer, _)| matches!(timer, Timer::OperationDeadline { op: o } if *o == op))
        .map(|(timer, _)| timer.clone())
        .unwrap();
    let now = shell.mono + 100;
    shell.at(now);
    shell.hold = |_| false;
    shell.send(Event::AlarmFinished {
        op,
        cell,
        epoch,
        now_ms: wall(now),
        now_mono_ms: now,
        result: Ok((AlarmSnapshot::without_wake(None), true, None)),
    });
    let at = shell.mono + DEADLINE_MS;
    advance_with_renewals(&mut shell, at);
    let effects = shell.send(Event::TimerFired {
        timer: deadline,
        now_ms: wall(at),
        now_mono_ms: at,
    });
    assert!(
        effects.is_empty(),
        "a stale deadline does nothing: {effects:?}"
    );
    assert_eq!(shell.fire_alarms(), 1);
}

// ===================================================================================================== reset

/// Cello 0028, plus the abort: a reset while the alarm handler is still running settles the firing (its op retired,
/// its late answer ignored, its deadline stale) and tells the shell to stop that copy.
#[test]
fn a_reset_aborts_and_settles_a_running_alarm() {
    let mut shell = Shell::new(4, hold_alarm_io);
    shell.start();
    let (op, cell, epoch) = fire_due_alarm(&mut shell, "a");
    let reset = reset_by_failed_proof(&mut shell, "a", epoch, 7);
    assert!(
        reset.iter().any(
            |effect| matches!(effect, Effect::AbortAlarm { op: o, cell: c } if *o == op && c == "a")
        ),
        "the reset tells the shell to stop the running copy: {reset:?}"
    );
    // The running copy answers late: nothing happens (its op was retired).
    let now = shell.mono + 50;
    shell.at(now);
    let late = shell.send(Event::AlarmFinished {
        op,
        cell: cell.clone(),
        epoch,
        now_ms: wall(now),
        now_mono_ms: now,
        result: Ok((AlarmSnapshot::without_wake(None), true, None)),
    });
    assert!(
        !late
            .iter()
            .any(|effect| matches!(effect, Effect::FireAlarm { .. })),
        "a retired firing's late answer fires nothing: {late:?}"
    );
    // Its deadline, if it fires, is stale too.
    let at = shell.mono + DEADLINE_MS + 1;
    advance_with_renewals(&mut shell, at);
    fire_due_watch_timers(&mut shell, at);
    assert_eq!(
        fire_alarm_ops(&shell, "a"),
        vec![op],
        "nothing re-fires without a new activation"
    );
}

/// The review's failing case: reset, then the cell comes back and its still-due alarm fires again.
/// Two FireAlarms are expected; what must not happen is a second copy while the first runs and nobody told the
/// shell to stop it.
#[test]
fn reset_then_reactivation_never_leaves_an_unstopped_copy_beside_the_new_one() {
    let mut shell = Shell::new(4, hold_alarm_io);
    shell.start();
    let (op1, _cell, epoch) = fire_due_alarm(&mut shell, "a");
    reset_by_failed_proof(&mut shell, "a", epoch, 7);
    let now = shell.mono + 600;
    advance_with_renewals(&mut shell, now);
    fire_due_watch_timers(&mut shell, now);
    let now = shell.mono + 1_000;
    advance_with_renewals(&mut shell, now);
    shell.serve(8, "a");
    shell.observe_alarm("a", wall(shell.mono) as i64 - 1);
    let now = shell.mono;
    fire_due_watch_timers(&mut shell, now);
    let fired = fire_alarm_ops(&shell, "a");
    let first_still_running = shell
        .held
        .iter()
        .any(|effect| matches!(effect, Effect::FireAlarm { op, .. } if *op == op1));
    assert!(
        !(fired.len() >= 2 && first_still_running && !aborted(&shell, op1)),
        "two copies of cell a's alarm run at once and nobody stopped the first: FireAlarm ops {fired:?}"
    );
    assert!(aborted(&shell, op1), "the first copy was told to stop");
}

/// A lost answer, with the contract the shell now keeps (cellobjects/actor.rs, Effect::FireAlarm): a firing is ALWAYS
/// answered within the handler budget + 2 operation deadlines (re-sent abort, then a failed answer). The drain's
/// abort is sent once; the copy never answers by itself; at the shell's backstop the core gets Err and the drain
/// hands the cell off. (Upstream's own deadline settled it; with the deadline watch-only and no shell backstop
/// the cell was pinned for ever.)
#[test]
fn a_drain_hands_off_a_cell_whose_alarm_the_shell_has_to_answer() {
    const BUDGET_MS: u64 = 300_000; // the default CELLOBJECTS_HANDLER_BUDGET_S
    let mut shell = Shell::new(4, hold_alarm_io);
    shell.start();
    let (op, cell, epoch) = fire_due_alarm(&mut shell, "a");
    let drain = shell.send(Event::ReleaseAll);
    assert!(
        drain.iter().any(
            |effect| matches!(effect, Effect::CancelCellActivity { alarm: Some(o), .. } if *o == op)
        ),
        "the drain asks the shell to abort the running alarm: {drain:?}"
    );
    let started = shell.mono;
    let backstop = started + BUDGET_MS + 2 * DEADLINE_MS;
    let mut k = 1;
    while started + k * DEADLINE_MS + 1 < backstop {
        let at = started + k * DEADLINE_MS + 1;
        advance_with_renewals(&mut shell, at);
        fire_due_watch_timers(&mut shell, at);
        k += 1;
    }
    let handed_off_early = shell
        .log
        .iter()
        .any(|effect| matches!(effect, Effect::EnsureDurable { cell, .. } if cell == "a"));
    assert!(
        !handed_off_early,
        "while the copy may still run, the cell is not handed off"
    );
    // The shell's backstop answers the firing as failed.
    advance_with_renewals(&mut shell, backstop);
    shell.take_held(|effect| matches!(effect, Effect::FireAlarm { op: o, .. } if *o == op));
    shell.send(Event::AlarmFinished {
        op,
        cell,
        epoch,
        now_ms: wall(backstop),
        now_mono_ms: backstop,
        result: Err(Failure::Ambiguous),
    });
    fire_due_watch_timers(&mut shell, backstop);
    let handed_off = shell
        .log
        .iter()
        .any(|effect| matches!(effect, Effect::EnsureDurable { cell, .. } if cell == "a"));
    assert!(
        handed_off,
        "once the shell answers, the drain hands cell a off"
    );
}

// ===================================================================================================== fuzz

/// Random schedules over two cells: alarms (some slow, some failing, some never answering until the shell's
/// backstop), deadline expiries, resets by failed proofs, re-activations, and a drain at the end. The lease is
/// healthy here (the lease side is not tested here). Invariants:
///   (1) `State::validate` after every event (the Shell does it);
///   (2) a FireAlarm for a cell never starts while an earlier copy of that cell is unanswered and was NOT told to
///       stop (AbortAlarm or a drain's CancelCellActivity with that alarm);
///   (3) the drain at the end hands off every cell once the shell answers what it holds.
#[test]
fn random_alarm_schedules_keep_one_unstopped_copy_and_drains_finish() {
    let seeds: u64 = std::env::var("ALARM_FUZZ_SEEDS")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(300);
    let (mut fires, mut resets, mut expiries, mut aborts, mut handoffs) =
        (0usize, 0usize, 0usize, 0usize, 0usize);
    for seed in 1..=seeds {
        let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
        let mut shell = Shell::new(4, hold_alarm_io);
        shell.start();
        // op -> (cell, epoch, fired at)
        let mut running: BTreeMap<u64, (String, u64, u64)> = BTreeMap::new();
        let mut logged = 0usize;
        let mut request = 100u64;
        for step in 0..600 {
            // Keep the lease renewed (healthy store).
            let renew = shell.renew_timer_at();
            if renew <= shell.mono + 2_000 {
                let at = renew.max(shell.mono);
                shell.fire_latest(at, |timer| matches!(timer, Timer::NodeLeaseRenew { .. }));
            }
            let new_effects: Vec<Effect> = shell.log[logged..].to_vec();
            for effect in new_effects {
                match effect {
                    Effect::FireAlarm {
                        op, cell, epoch, ..
                    } => {
                        let blocking: Vec<u64> = running
                            .iter()
                            .filter(|(o, (c, _, _))| {
                                *c == cell && !aborted(&shell, **o) && !drain_aborted(&shell, **o)
                            })
                            .map(|(o, _)| *o)
                            .collect();
                        assert!(
                            blocking.is_empty(),
                            "seed {seed} step {step}: a second copy of {cell}'s alarm (op {op}) while op(s) \
                             {blocking:?} run and were not told to stop"
                        );
                        running.insert(op, (cell, epoch, shell.mono));
                        fires += 1;
                    }
                    Effect::AbortAlarm { .. } => aborts += 1,
                    _ => {}
                }
            }
            logged = shell.log.len();
            let dt = [0, 1, 50, 300, 1_000, 5_000, 16_000][rng.below(7) as usize];
            let now = shell.mono + dt;
            match rng.below(8) {
                0 | 1 => {
                    let cell = if rng.below(2) == 0 { "a" } else { "b" };
                    request += 1;
                    shell.at(now);
                    let effects = shell.send(Event::RequestAt {
                        request,
                        cell: cell.into(),
                        now_mono_ms: now,
                    });
                    if effects.iter().any(|e| matches!(e, Effect::Complete { request: r, result: Ok(cellobjects_logic::Route::Local) } if *r == request)) {
                        if rng.below(2) == 0 {
                            shell.observe_alarm(cell, wall(now) as i64 + rng.below(20_000) as i64 - 5_000);
                        }
                        if rng.below(4) == 0 {
                            // a write whose proof fails: a reset
                            let epoch = shell.owners.get(cell).map(|record| record.epoch);
                            shell.send(Event::OutputAt {
                                request,
                                channel: Channel::Response,
                                position: Some(rng.below(1_000) + 1),
                                observed: None,
                                epoch,
                                now_mono_ms: now,
                            });
                            if let Some(index) = shell.held.iter().position(|e| matches!(e, Effect::AwaitDurable { .. })) {
                                let Effect::AwaitDurable { op, .. } = shell.held.remove(index) else { unreachable!() };
                                shell.send(Event::DurableReached {
                                    op,
                                    result: Err(Failure::Ambiguous),
                                    source: cellobjects_logic::ProofSource::Fleet,
                                });
                                resets += 1;
                            }
                        }
                        shell.send(Event::ActivityFinished { request });
                    }
                }
                2 | 3 => {
                    let due: Vec<(Timer, u64)> = shell
                        .timers
                        .iter()
                        .filter(|(timer, when)| {
                            *when <= now
                                && matches!(
                                    timer,
                                    Timer::OperationDeadline { .. } | Timer::CellAlarm { .. }
                                )
                        })
                        .cloned()
                        .collect();
                    if !due.is_empty() {
                        shell.at(now);
                        let (timer, _) = due[rng.below(due.len() as u64) as usize].clone();
                        if let Timer::OperationDeadline { op } = &timer {
                            if running.contains_key(op) {
                                expiries += 1;
                            }
                        }
                        shell.timers.retain(|(t, _)| *t != timer);
                        shell.send(Event::TimerFired {
                            timer,
                            now_ms: wall(now),
                            now_mono_ms: now,
                        });
                    }
                }
                4 | 5 => {
                    // a running copy answers -- unless it is a "never answers" copy, which only the shell's backstop
                    // answers (handler budget + 2 deadlines after it fired)
                    if let Some((&op, (cell, epoch, fired_at))) =
                        running.iter().next().map(|(o, v)| (o, v.clone()))
                    {
                        let silent = op % 5 == 0;
                        let backstop_due = now >= fired_at + 300_000 + 2 * DEADLINE_MS;
                        if !silent || backstop_due || aborted(&shell, op) {
                            if let Some(index) = shell.held.iter().position(
                                |e| matches!(e, Effect::FireAlarm { op: o, .. } if *o == op),
                            ) {
                                shell.held.remove(index);
                            }
                            running.remove(&op);
                            shell.at(now);
                            let result = match rng.below(3) {
                                _ if silent => Err(Failure::Ambiguous),
                                0 => Err(Failure::Definite),
                                1 => Ok((
                                    AlarmSnapshot::without_wake(None),
                                    true,
                                    Some(rng.below(1_000) + 1),
                                )),
                                _ => Ok((AlarmSnapshot::without_wake(None), true, None)),
                            };
                            shell.send(Event::AlarmFinished {
                                op,
                                cell,
                                epoch,
                                now_ms: wall(now),
                                now_mono_ms: now,
                                result,
                            });
                        }
                    }
                }
                _ => {
                    // a held durability proof (an alarm's commit) settles
                    if let Some(index) = shell
                        .held
                        .iter()
                        .position(|e| matches!(e, Effect::AwaitDurable { .. }))
                    {
                        let Effect::AwaitDurable { op, position, .. } = shell.held.remove(index)
                        else {
                            unreachable!()
                        };
                        shell.at(now);
                        let result = if rng.below(4) == 0 {
                            resets += 1;
                            Err(Failure::Ambiguous)
                        } else {
                            Ok(position)
                        };
                        shell.send(Event::DurableReached {
                            op,
                            result,
                            source: cellobjects_logic::ProofSource::Fleet,
                        });
                    }
                }
            }
        }
        // (3) a drain at the end: answer what the shell holds (as it would within its backstop), then every cell
        // is handed off.
        let drain_from = shell.log.len();
        shell.send(Event::ReleaseAll);
        // every request the schedule started ends (a real shell's handlers end; one that queued behind an
        // activation was answered later than the step that sent it)
        for r in 101..=request {
            shell.send(Event::ActivityFinished { request: r });
        }
        for _ in 0..40 {
            let now = shell.mono + DEADLINE_MS;
            advance_with_renewals(&mut shell, now);
            while let Some(index) = shell
                .held
                .iter()
                .position(|e| matches!(e, Effect::FireAlarm { .. } | Effect::AwaitDurable { .. }))
            {
                match shell.held.remove(index) {
                    Effect::FireAlarm {
                        op, cell, epoch, ..
                    } => {
                        running.remove(&op);
                        shell.send(Event::AlarmFinished {
                            op,
                            cell,
                            epoch,
                            now_ms: wall(now),
                            now_mono_ms: now,
                            result: Err(Failure::Ambiguous),
                        });
                    }
                    Effect::AwaitDurable { op, position, .. } => {
                        shell.send(Event::DurableReached {
                            op,
                            result: Ok(position),
                            source: cellobjects_logic::ProofSource::Fleet,
                        });
                    }
                    _ => unreachable!(),
                }
            }
            fire_due_watch_timers(&mut shell, now);
        }
        if std::env::var("ALARM_FUZZ_TRACE").is_ok_and(|s| s == seed.to_string()) {
            let from = drain_from.saturating_sub(40);
            for effect in shell.log[from..].iter() {
                if !matches!(
                    effect,
                    Effect::ScheduleTimer {
                        timer: Timer::NodeLeaseRenew { .. } | Timer::NodeLeaseFence { .. },
                        ..
                    } | Effect::CasNodeLease { .. }
                ) {
                    eprintln!("  {effect:?}");
                }
            }
            eprintln!(
                "halt: {:?} at index {from} of {}",
                shell
                    .log
                    .iter()
                    .zip(&shell.log_mono)
                    .find(|(e, _)| matches!(e, Effect::Halt { .. })),
                shell.log.len()
            );
            eprintln!("held: {:?}", shell.held);
            eprintln!(
                "timers pending: {:?}",
                shell
                    .timers
                    .iter()
                    .filter(|(t, _)| !matches!(
                        t,
                        Timer::NodeLeaseRenew { .. } | Timer::NodeLeaseFence { .. }
                    ))
                    .collect::<Vec<_>>()
            );
        }
        // Every cell the drain started handing off (quiesced) finished the handoff (released its record): nothing
        // pins it. A cell a reset stopped BEFORE the drain is not resident and keeps its record until a request or
        // a peer's takeover (upstream behaviour, not this patch's).
        let drained = &shell.log[drain_from..];
        for cell in ["a", "b"] {
            let quiesced = drained
                .iter()
                .any(|e| matches!(e, Effect::CancelCellActivity { cell: c, .. } if c == cell));
            let released = drained
                .iter()
                .any(|e| matches!(e, Effect::ReleaseOwner { cell: c, .. } if c == cell));
            if quiesced && !released {
                panic!(
                    "seed {seed}: the drain began handing cell {cell} off but never released it"
                );
            }
            if quiesced {
                handoffs += 1;
            }
        }
    }
    eprintln!("alarm fuzz: {seeds} seeds, {fires} fires, {expiries} deadline expiries while a copy ran, {resets} resets, {aborts} aborts on reset, {handoffs} drained handoffs");
    assert!(
        fires > seeds as usize && expiries > 0 && resets > 0 && aborts > 0 && handoffs > 0,
        "the schedules reached the paths under test"
    );
}

fn drain_aborted(shell: &Shell, op: u64) -> bool {
    shell.log.iter().any(
        |effect| matches!(effect, Effect::CancelCellActivity { alarm: Some(o), .. } if *o == op),
    )
}
