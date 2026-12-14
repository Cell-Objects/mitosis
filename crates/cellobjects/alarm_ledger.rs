//! Alarm single flight, as the logs show it: one running copy of an object's
//! alarm at a time.
//!
//! The shell notes here every alarm copy it starts, when a copy is told to
//! stop, and when each one ends, so its logs can answer, weeks later, whether
//! single flight held:
//!
//! - `alarm_summary` (info, at most every `CELLOBJECTS_ALARM_SUMMARY_S`, by
//!   default an hour, while alarms run): the counts since the process started,
//!   and `single_flight=held` or `single_flight=BROKEN`.
//! - `alarm_second_copy` (error): a copy started while an earlier copy of the
//!   same object still ran and nothing had told it to stop. Single flight
//!   exists to prevent exactly this; the line should never appear.
//! - `alarm_copy_beside_stopping` (info): a copy started while an earlier one,
//!   already told to stop by a reset or a drain, had not ended yet.
//! - `alarm_stopped_copy_ended` (info): a copy told to stop has ended;
//!   `stop_took_ms` says how long it ran on after the stop.
//! - `alarm_copy_started` and `alarm_copy_ended` (debug): every copy, for
//!   `RUST_LOG=info,cellobjects::alarm_ledger=debug`.
//!
//! A node sees only its own copies. When a drain hands an object to another
//! node, the donor's `alarm_stopped_copy_ended` line and the successor's first
//! `alarm_copy_started` line show whether the two overlapped.

use std::collections::HashMap;
use std::sync::{Mutex, MutexGuard, OnceLock};

use cellobjects_logic::OpId;

/// Why a running copy was told to stop.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StopReason {
    /// The object's runtime was reset while the copy ran.
    Reset,
    /// A drain or a generation swap moved the object.
    Drain,
    /// The copy outlived its handler budget, and the abort was sent again.
    Budget,
}

impl StopReason {
    fn as_str(self) -> &'static str {
        match self {
            Self::Reset => "reset",
            Self::Drain => "drain",
            Self::Budget => "budget",
        }
    }
}

/// Counts since the process started.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct AlarmCounts {
    pub started: u64,
    pub finished_ok: u64,
    pub finished_failed: u64,
    pub ran_long: u64,
    pub stopped_on_reset: u64,
    pub stopped_on_drain: u64,
    pub abort_resent: u64,
    pub answer_lost: u64,
    pub second_copies: u64,
    pub beside_stopping: u64,
    pub longest_ms: u64,
    pub longest_stop_ms: u64,
}

/// What a new copy found when it started.
#[derive(Debug, PartialEq, Eq)]
pub enum Start {
    Alone,
    BesideStopping {
        other_op: OpId,
        stop_asked_ms_ago: u64,
    },
    SecondCopy {
        other_op: OpId,
        other_running_ms: u64,
    },
}

/// How a copy ended.
#[derive(Debug, PartialEq, Eq)]
pub struct End {
    pub ran_ms: u64,
    pub stop: Option<(StopReason, u64)>,
}

struct RunningCopy {
    op: OpId,
    started_ms: u64,
    stop: Option<(StopReason, u64)>,
}

/// The running copies of every object, and the counts. Times are monotonic
/// milliseconds supplied by the caller.
#[derive(Default)]
pub struct AlarmLedger {
    running: HashMap<String, Vec<RunningCopy>>,
    counts: AlarmCounts,
    last_summary_ms: Option<u64>,
}

impl AlarmLedger {
    pub fn started(&mut self, cell: &str, op: OpId, now_ms: u64) -> Start {
        self.counts.started += 1;
        let copies = self.running.entry(cell.to_string()).or_default();
        let start = if let Some(other) = copies.iter().find(|copy| copy.stop.is_none()) {
            self.counts.second_copies += 1;
            Start::SecondCopy {
                other_op: other.op,
                other_running_ms: now_ms.saturating_sub(other.started_ms),
            }
        } else if let Some(other) = copies.first() {
            self.counts.beside_stopping += 1;
            let asked_ms = other.stop.map_or(now_ms, |(_, at)| at);
            Start::BesideStopping {
                other_op: other.op,
                stop_asked_ms_ago: now_ms.saturating_sub(asked_ms),
            }
        } else {
            Start::Alone
        };
        copies.push(RunningCopy {
            op,
            started_ms: now_ms,
            stop: None,
        });
        start
    }

    /// Note that copy `op` was told to stop. Only the first reason counts; a
    /// copy that has already ended is not found.
    pub fn stop_asked(&mut self, cell: &str, op: OpId, reason: StopReason, now_ms: u64) {
        let copy = self
            .running
            .get_mut(cell)
            .and_then(|copies| copies.iter_mut().find(|copy| copy.op == op));
        if let Some(copy) = copy {
            if copy.stop.is_none() {
                copy.stop = Some((reason, now_ms));
                match reason {
                    StopReason::Reset => self.counts.stopped_on_reset += 1,
                    StopReason::Drain => self.counts.stopped_on_drain += 1,
                    StopReason::Budget => {}
                }
            }
        }
    }

    pub fn ran_long(&mut self) {
        self.counts.ran_long += 1;
    }

    pub fn abort_resent(&mut self) {
        self.counts.abort_resent += 1;
    }

    pub fn answer_lost(&mut self) {
        self.counts.answer_lost += 1;
    }

    pub fn finished(&mut self, cell: &str, op: OpId, ok: bool, now_ms: u64) -> Option<End> {
        let copies = self.running.get_mut(cell)?;
        let index = copies.iter().position(|copy| copy.op == op)?;
        let copy = copies.remove(index);
        if copies.is_empty() {
            self.running.remove(cell);
        }
        if ok {
            self.counts.finished_ok += 1;
        } else {
            self.counts.finished_failed += 1;
        }
        let ran_ms = now_ms.saturating_sub(copy.started_ms);
        self.counts.longest_ms = self.counts.longest_ms.max(ran_ms);
        let stop = copy
            .stop
            .map(|(reason, at)| (reason, now_ms.saturating_sub(at)));
        if let Some((_, took_ms)) = stop {
            self.counts.longest_stop_ms = self.counts.longest_stop_ms.max(took_ms);
        }
        Some(End { ran_ms, stop })
    }

    /// The counts and the number of copies running now, once `every_ms` has
    /// passed since the last summary (or since the first event).
    pub fn summary_due(&mut self, now_ms: u64, every_ms: u64) -> Option<(AlarmCounts, usize)> {
        let last = *self.last_summary_ms.get_or_insert(now_ms);
        if now_ms.saturating_sub(last) < every_ms {
            return None;
        }
        self.last_summary_ms = Some(now_ms);
        let running = self.running.values().map(Vec::len).sum();
        Some((self.counts, running))
    }
}

fn ledger() -> MutexGuard<'static, AlarmLedger> {
    static LEDGER: OnceLock<Mutex<AlarmLedger>> = OnceLock::new();
    LEDGER
        .get_or_init(Default::default)
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn summary_every_ms() -> u64 {
    static EVERY_MS: OnceLock<u64> = OnceLock::new();
    *EVERY_MS.get_or_init(|| {
        crate::env_vars::positive_or("CELLOBJECTS_ALARM_SUMMARY_S", 3600_u64)
            .expect("validated CELLOBJECTS_ALARM_SUMMARY_S")
            .saturating_mul(1000)
    })
}

/// A copy of `cell`'s alarm is starting.
pub fn copy_started(cell: &str, op: OpId) {
    let now_ms = crate::asyncrt::mono_ms();
    let (start, summary) = {
        let mut ledger = ledger();
        let start = ledger.started(cell, op, now_ms);
        (start, ledger.summary_due(now_ms, summary_every_ms()))
    };
    match start {
        Start::Alone => tracing::debug!(event = "alarm_copy_started", %cell, op),
        Start::BesideStopping {
            other_op,
            stop_asked_ms_ago,
        } => tracing::info!(
            event = "alarm_copy_beside_stopping",
            %cell,
            op,
            other_op,
            stop_asked_ms_ago,
            "an alarm copy started while an earlier copy of the same object, already told to stop, was still ending"
        ),
        Start::SecondCopy {
            other_op,
            other_running_ms,
        } => tracing::error!(
            event = "alarm_second_copy",
            %cell,
            op,
            other_op,
            other_running_ms,
            "a second copy of an object's alarm started while the first still ran and nothing had told it to stop: single flight broken"
        ),
    }
    log_summary(summary);
}

/// Copy `op` of `cell`'s alarm was told to stop.
pub fn stop_asked(cell: &str, op: OpId, reason: StopReason) {
    ledger().stop_asked(cell, op, reason, crate::asyncrt::mono_ms());
}

pub fn ran_long() {
    ledger().ran_long();
}

pub fn abort_resent() {
    ledger().abort_resent();
}

pub fn answer_lost() {
    ledger().answer_lost();
}

/// Copy `op` of `cell`'s alarm has ended, or the shell settled it as failed.
pub fn copy_ended(cell: &str, op: OpId, ok: bool) {
    let now_ms = crate::asyncrt::mono_ms();
    let (end, summary) = {
        let mut ledger = ledger();
        let end = ledger.finished(cell, op, ok, now_ms);
        (end, ledger.summary_due(now_ms, summary_every_ms()))
    };
    let outcome = if ok { "ok" } else { "failed" };
    match end {
        Some(End {
            ran_ms,
            stop: Some((reason, stop_took_ms)),
        }) => tracing::info!(
            event = "alarm_stopped_copy_ended",
            %cell,
            op,
            reason = reason.as_str(),
            stop_took_ms,
            ran_ms,
            outcome,
            "an alarm copy that was told to stop has ended"
        ),
        Some(End { ran_ms, stop: None }) => {
            tracing::debug!(event = "alarm_copy_ended", %cell, op, ran_ms, outcome)
        }
        None => {}
    }
    log_summary(summary);
}

fn log_summary(summary: Option<(AlarmCounts, usize)>) {
    let Some((counts, running_now)) = summary else {
        return;
    };
    tracing::info!(
        event = "alarm_summary",
        single_flight = if counts.second_copies == 0 {
            "held"
        } else {
            "BROKEN"
        },
        started = counts.started,
        finished_ok = counts.finished_ok,
        finished_failed = counts.finished_failed,
        running_now,
        ran_long = counts.ran_long,
        stopped_on_reset = counts.stopped_on_reset,
        stopped_on_drain = counts.stopped_on_drain,
        abort_resent = counts.abort_resent,
        answer_lost = counts.answer_lost,
        second_copies = counts.second_copies,
        beside_stopping = counts.beside_stopping,
        longest_ms = counts.longest_ms,
        longest_stop_ms = counts.longest_stop_ms,
        "alarm copies since this process started"
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn one_copy_after_another_is_single_flight() {
        let mut ledger = AlarmLedger::default();
        assert_eq!(ledger.started("a", 1, 0), Start::Alone);
        assert_eq!(
            ledger.finished("a", 1, true, 40_000),
            Some(End {
                ran_ms: 40_000,
                stop: None
            })
        );
        assert_eq!(ledger.started("a", 2, 41_000), Start::Alone);
        // Another object's alarm at the same time is no second copy.
        assert_eq!(ledger.started("b", 3, 41_000), Start::Alone);
        assert_eq!(ledger.counts.second_copies, 0);
        assert_eq!(ledger.counts.longest_ms, 40_000);
    }

    #[test]
    fn a_copy_beside_one_nobody_stopped_is_a_second_copy() {
        // Upstream's deadline re-fire: copy 2 starts 15.5 s into copy 1.
        let mut ledger = AlarmLedger::default();
        ledger.started("a", 1, 0);
        assert_eq!(
            ledger.started("a", 2, 15_500),
            Start::SecondCopy {
                other_op: 1,
                other_running_ms: 15_500
            }
        );
        assert_eq!(ledger.counts.second_copies, 1);
    }

    #[test]
    fn a_copy_beside_one_told_to_stop_is_not_a_second_copy() {
        // A reset stops copy 1; the object comes back and fires copy 2 while
        // copy 1 is still ending; copy 1 ends 30 ms after its stop.
        let mut ledger = AlarmLedger::default();
        ledger.started("a", 1, 0);
        ledger.stop_asked("a", 1, StopReason::Reset, 5_000);
        assert_eq!(
            ledger.started("a", 2, 5_010),
            Start::BesideStopping {
                other_op: 1,
                stop_asked_ms_ago: 10
            }
        );
        assert_eq!(
            ledger.finished("a", 1, false, 5_030),
            Some(End {
                ran_ms: 5_030,
                stop: Some((StopReason::Reset, 30))
            })
        );
        assert_eq!(ledger.counts.second_copies, 0);
        assert_eq!(ledger.counts.beside_stopping, 1);
        assert_eq!(ledger.counts.stopped_on_reset, 1);
        assert_eq!(ledger.counts.longest_stop_ms, 30);
    }

    #[test]
    fn only_the_first_stop_counts_and_an_ended_copy_is_not_found() {
        let mut ledger = AlarmLedger::default();
        ledger.started("a", 1, 0);
        ledger.stop_asked("a", 1, StopReason::Drain, 100);
        ledger.stop_asked("a", 1, StopReason::Budget, 200);
        assert_eq!(
            ledger.finished("a", 1, false, 300),
            Some(End {
                ran_ms: 300,
                stop: Some((StopReason::Drain, 200))
            })
        );
        ledger.stop_asked("a", 1, StopReason::Reset, 400);
        assert_eq!(ledger.finished("a", 1, false, 500), None);
        assert_eq!(ledger.counts.stopped_on_drain, 1);
        assert_eq!(ledger.counts.stopped_on_reset, 0);
        assert_eq!(ledger.counts.finished_failed, 1);
    }

    #[test]
    fn the_summary_comes_once_per_interval_with_the_running_copies() {
        let mut ledger = AlarmLedger::default();
        ledger.started("a", 1, 0);
        assert_eq!(ledger.summary_due(0, 3_600_000), None);
        assert_eq!(ledger.summary_due(3_599_999, 3_600_000), None);
        let (counts, running_now) = ledger.summary_due(3_600_000, 3_600_000).unwrap();
        assert_eq!((counts.started, running_now), (1, 1));
        assert_eq!(ledger.summary_due(3_600_001, 3_600_000), None);
    }
}
