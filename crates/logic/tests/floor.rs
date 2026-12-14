// Apache-2.0, like the crate it tests. Not upstream: the decision core's own
// tests are not public.
//
// The stateless pool's floor (`PoolLimits::min_live`) as `retire` sees it,
// and `refresh`, which replaces a floor isolate once it has served a period.

use cellobjects_logic::isolate::*;

const PERIOD: u64 = 900_000;

fn limits(min_live: usize) -> PoolLimits {
    PoolLimits {
        grow_at: 2,
        shrink_under: 1,
        min_live,
        max_stateless: 2,
        max_requests: None,
        max_cells: 32,
    }
}

fn iso(turns: usize, requests: usize, cells: usize, retiring: bool) -> IsolateLoad {
    IsolateLoad {
        turns,
        requests,
        cells,
        retiring,
        started_ms: 0,
    }
}

fn born(started_ms: u64) -> IsolateLoad {
    IsolateLoad {
        started_ms,
        ..IsolateLoad::default()
    }
}

fn pool(min_live: usize, isolates: Vec<IsolateLoad>) -> PoolLoad {
    PoolLoad {
        isolates,
        limits: limits(min_live),
    }
}

// ---- retire with a floor ---------------------------------------------------

#[test]
fn floor_keeps_the_last_idle_isolate() {
    assert_eq!(retire(&pool(1, vec![iso(0, 0, 0, false)])), None);
    // Upstream (min_live 0) retires it.
    assert_eq!(retire(&pool(0, vec![iso(0, 0, 0, false)])), Some(0));
}

#[test]
fn a_burst_still_shrinks_back_to_one() {
    assert_eq!(
        retire(&pool(1, vec![iso(0, 0, 0, false), iso(0, 0, 0, false)])),
        Some(1)
    );
    assert_eq!(
        retire(&pool(1, vec![iso(0, 0, 0, false), iso(0, 0, 0, true)])),
        None
    );
}

#[test]
fn retiring_isolates_do_not_count_toward_the_floor() {
    let p = pool(1, vec![iso(0, 5, 0, true), iso(0, 0, 0, true)]);
    assert_eq!(retire(&p), None);
    assert_eq!(place(&p), Placement::Grow);
    assert_eq!(admit(&p, true), Ok(Placement::Grow));
}

#[test]
fn floor_holds_with_suspended_requests() {
    assert_eq!(retire(&pool(1, vec![iso(0, 1000, 0, false)])), None);
    assert_eq!(retire(&pool(0, vec![iso(0, 1000, 0, false)])), Some(0));
}

#[test]
fn a_busy_last_isolate_is_kept_with_or_without_the_floor() {
    assert_eq!(retire(&pool(1, vec![iso(1, 1, 0, false)])), None);
    assert_eq!(retire(&pool(0, vec![iso(1, 1, 0, false)])), None);
}

#[test]
fn a_floor_above_the_ceiling_retires_nothing() {
    assert_eq!(
        retire(&pool(5, vec![iso(0, 0, 0, false), iso(0, 0, 0, false)])),
        None
    );
}

#[test]
fn a_cell_pool_is_unchanged() {
    assert_eq!(retire(&pool(0, vec![iso(0, 0, 0, false)])), Some(0));
    assert_eq!(retire(&pool(0, vec![iso(0, 0, 1, false)])), None);
}

// ---- refresh ----------------------------------------------------------------

#[test]
fn refreshes_the_floor_isolate_once_it_has_served_a_period() {
    let p = pool(1, vec![born(1_000)]);
    assert_eq!(refresh(&p, 1_000 + PERIOD, PERIOD, false), Some(0));
    assert_eq!(refresh(&p, 1_000 + PERIOD + 1, PERIOD, false), Some(0));
}

#[test]
fn does_not_refresh_before_the_period() {
    let p = pool(1, vec![born(1_000)]);
    assert_eq!(refresh(&p, 1_000, PERIOD, false), None);
    assert_eq!(refresh(&p, 1_000 + PERIOD - 1, PERIOD, false), None);
}

#[test]
fn does_not_refresh_while_a_turn_runs_or_waits() {
    let busy = IsolateLoad {
        turns: 1,
        ..born(0)
    };
    assert_eq!(
        refresh(&pool(1, vec![busy]), PERIOD * 10, PERIOD, false),
        None
    );
    let queued = IsolateLoad {
        turns: usize::MAX,
        ..born(0)
    };
    assert_eq!(
        refresh(&pool(1, vec![queued]), PERIOD * 10, PERIOD, false),
        None
    );
}

#[test]
fn suspended_requests_do_not_block_a_refresh() {
    // Long polls finish in the old isolate, which frees after them.
    let polling = IsolateLoad {
        requests: 1_000,
        ..born(0)
    };
    assert_eq!(
        refresh(&pool(1, vec![polling]), PERIOD, PERIOD, false),
        Some(0)
    );
}

#[test]
fn never_refreshes_while_the_node_is_shedding() {
    assert_eq!(
        refresh(&pool(1, vec![born(0)]), PERIOD * 10, PERIOD, true),
        None
    );
}

#[test]
fn a_zero_period_turns_it_off() {
    assert_eq!(refresh(&pool(1, vec![born(0)]), u64::MAX, 0, false), None);
}

#[test]
fn a_cell_pool_is_never_refreshed() {
    // min_live 0: upstream's reap already frees an empty cell isolate.
    assert_eq!(
        refresh(&pool(0, vec![born(0)]), PERIOD * 10, PERIOD, false),
        None
    );
}

#[test]
fn above_the_floor_retire_does_the_work() {
    let p = pool(1, vec![born(0), born(0)]);
    assert_eq!(refresh(&p, PERIOD * 10, PERIOD, false), None);
    assert_eq!(retire(&p), Some(1));
}

#[test]
fn an_empty_or_all_retiring_pool_has_nothing_to_refresh() {
    assert_eq!(refresh(&pool(1, vec![]), PERIOD * 10, PERIOD, false), None);
    let retiring = IsolateLoad {
        retiring: true,
        ..born(0)
    };
    assert_eq!(
        refresh(
            &pool(1, vec![retiring, retiring]),
            PERIOD * 10,
            PERIOD,
            false
        ),
        None
    );
}

#[test]
fn a_retiring_isolate_is_not_the_one_refreshed() {
    // The old one is already draining (a refresh or a condemnation); the
    // live one is young, so nothing is due.
    let old = IsolateLoad {
        retiring: true,
        ..born(0)
    };
    let p = pool(1, vec![old, born(PERIOD * 9)]);
    assert_eq!(refresh(&p, PERIOD * 9 + 10, PERIOD, false), None);
    // Its draining requests do not count as turns of the live pool either.
    let draining = IsolateLoad {
        retiring: true,
        turns: 3,
        ..born(0)
    };
    let p = pool(1, vec![draining, born(0)]);
    assert_eq!(refresh(&p, PERIOD, PERIOD, false), Some(1));
}

#[test]
fn an_isolate_hosting_a_cell_is_never_refreshed() {
    let housed = IsolateLoad {
        cells: 1,
        ..born(0)
    };
    assert_eq!(
        refresh(&pool(1, vec![housed]), PERIOD * 10, PERIOD, false),
        None
    );
}

#[test]
fn a_clock_behind_the_start_reads_as_young() {
    // A start time after `now` (a failed refresh's restart, or a skewed
    // reading) never underflows into "very old".
    assert_eq!(
        refresh(&pool(1, vec![born(5_000)]), 1_000, PERIOD, false),
        None
    );
    assert_eq!(refresh(&pool(1, vec![born(u64::MAX)]), 0, 1, false), None);
}

#[test]
fn a_huge_period_never_fires() {
    assert_eq!(
        refresh(&pool(1, vec![born(0)]), u64::MAX - 1, u64::MAX, false),
        None
    );
    assert_eq!(
        refresh(&pool(1, vec![born(0)]), u64::MAX, u64::MAX, false),
        Some(0)
    );
}

#[test]
fn with_a_wider_floor_the_oldest_goes_first() {
    let p = pool(2, vec![born(500), born(100)]);
    assert_eq!(refresh(&p, PERIOD * 2, PERIOD, false), Some(1));
    // Equal ages: the lower slot, deterministically.
    let p = pool(2, vec![born(100), born(100)]);
    assert_eq!(refresh(&p, PERIOD * 2, PERIOD, false), Some(0));
}

// ---- settle_due (review R-A1) ------------------------------------------------

const MIB: u64 = 1 << 20;

#[test]
fn a_burst_on_a_small_heap_is_worth_a_collection() {
    // F2's case: built at 2.4 MiB, 55 MiB after a garbage burst.
    assert!(settle_due(2_400_000, 55 * MIB));
    // The Gateway after a busy spell: 16 -> 25 MiB (> 8 MiB and > 25%).
    assert!(settle_due(16 * MIB, 25 * MIB));
}

#[test]
fn ordinary_churn_is_not() {
    // The Gateway's settles that freed 1-3.5 MiB: 16-17 -> 19-20 MiB.
    assert!(!settle_due(16 * MIB, 20 * MIB));
    // Exactly 8 MiB of growth on a small heap is not more than 8 MiB.
    assert!(!settle_due(16 * MIB, 24 * MIB));
    assert!(settle_due(16 * MIB, 24 * MIB + 1));
}

#[test]
fn a_big_heap_needs_a_quarter_more() {
    // The review's case: 160 MB retained, a settle freed 0.3-0.9 MB.
    assert!(!settle_due(160_000_000, 160_000_000));
    assert!(!settle_due(160_000_000, 160_000_000 + 9 * MIB));
    assert!(!settle_due(160_000_000, 200_000_000));
    assert!(settle_due(160_000_000, 200_000_001));
}

#[test]
fn a_shrunk_or_unknown_heap_is_not() {
    assert!(!settle_due(50 * MIB, 10 * MIB));
    assert!(!settle_due(0, 0));
    assert!(!settle_due(0, 8 * MIB));
    // A baseline that was never measured (0) still needs the 8 MiB floor.
    assert!(settle_due(0, 8 * MIB + 1));
}

#[test]
fn extreme_values_do_not_overflow() {
    assert!(!settle_due(u64::MAX, u64::MAX));
    assert!(!settle_due(u64::MAX - 1, u64::MAX));
    assert!(settle_due(0, u64::MAX));
}
