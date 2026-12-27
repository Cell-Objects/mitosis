// Lines that end in "SHIELD" are new or changed by Reactive Technologies LLC,
// Copyright 2026. What is new in them is under the PolyForm Shield License 1.0.0
// only: see LICENSE at the top of the repository. The other lines stay under the
// licenses that NOTICE and THIRD-PARTY-NOTICES.txt name.

pub type IsolateId = usize;

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct HeapId(u64);

impl HeapId {
    pub const fn new(value: u64) -> Self {
        Self(value)
    }
}

impl std::fmt::Display for HeapId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct IsolateLoad {
    pub turns: usize,
    pub requests: usize,
    pub cells: usize,
    pub crowded: bool, // SHIELD
    pub retiring: bool,
    pub sockets: usize, // SHIELD
    pub started_ms: u64,
    pub stood_ms: u64, // SHIELD
    pub began_ms: u64, // SHIELD
    pub busy_permille: u32, // SHIELD
} // SHIELD

pub fn stood(before: u64, spent: u64, line: bool, most: u64) -> u64 { // SHIELD
    if line { // SHIELD
        before.saturating_add(spent).min(most) // SHIELD
    } else { // SHIELD
        before.saturating_sub(spent / 4) // SHIELD
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PoolLimits {
    pub grow_at: usize,
    pub behind_ms: u64, // SHIELD
    pub keep_ms: u64, // SHIELD
    pub shrink_under: usize,
    pub min_live: usize,
    pub max_stateless: usize,
    pub max_requests: Option<usize>,
    pub max_cells: usize,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PoolLoad {
    pub isolates: Vec<IsolateLoad>,
    pub limits: PoolLimits,
    pub now_ms: u64, // SHIELD
    pub needed_ms: u64, // SHIELD
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Refusal {
    NodeFull,
    NodePressured,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Placement {
    Existing(IsolateId),
    Grow,
}

impl PoolLoad {
    fn live(&self) -> impl Iterator<Item = (IsolateId, &IsolateLoad)> {
        self.isolates
            .iter()
            .enumerate()
            .filter(|(_, l)| !l.retiring)
    }

    fn live_count(&self) -> usize {
        self.live().count()
    }

    fn retiring_with_a_turn(&self) -> impl Iterator<Item = (IsolateId, &IsolateLoad)> { // SHIELD
        self.isolates
            .iter()
            .enumerate()
            .filter(|(_, l)| l.retiring && l.began_ms > 0) // SHIELD
    } // SHIELD

    fn below_the_ceiling(&self) -> bool { // SHIELD
        self.live_count() + self.retiring_with_a_turn().count() < self.limits.max_stateless // SHIELD
    }
}

pub fn admit(load: &PoolLoad, shedding: bool) -> Result<Placement, Refusal> {
    if let Some(max) = load.limits.max_requests {
        if requests_held(load) >= max { // SHIELD
            return Err(if shedding {
                Refusal::NodePressured
            } else {
                Refusal::NodeFull
            });
        }
    }
    Ok(place(load)) // SHIELD
} // SHIELD

pub fn requests_held(load: &PoolLoad) -> usize { // SHIELD
    load.isolates
        .iter()
        .map(|l| l.requests.saturating_sub(l.sockets)) // SHIELD
        .sum() // SHIELD
}

pub fn place(load: &PoolLoad) -> Placement {
    let live = load // SHIELD
        .live()
        .min_by_key(|(_, l)| (is_stuck(load, l), l.turns)); // SHIELD
    let place = match live { // SHIELD
        None if !load.below_the_ceiling() => { // SHIELD
            load.retiring_with_a_turn().min_by_key(|(_, l)| l.turns) // SHIELD
        } // SHIELD
        live => live, // SHIELD
    }; // SHIELD
    place.map_or(Placement::Grow, |(id, _)| Placement::Existing(id)) // SHIELD
} // SHIELD

fn is_behind(load: &PoolLoad, isolate: &IsolateLoad) -> bool { // SHIELD
    load.limits.behind_ms > 0 // SHIELD
        && isolate.turns >= load.limits.grow_at // SHIELD
        && isolate.stood_ms >= load.limits.behind_ms // SHIELD
} // SHIELD

fn is_stuck(load: &PoolLoad, isolate: &IsolateLoad) -> bool { // SHIELD
    load.limits.behind_ms > 0 // SHIELD
        && isolate.turns > 0 // SHIELD
        && isolate.began_ms > 0 // SHIELD
        && load.now_ms.saturating_sub(isolate.began_ms) >= load.limits.behind_ms // SHIELD
} // SHIELD

fn keeps_up(load: &PoolLoad, isolate: &IsolateLoad) -> bool { // SHIELD
    !is_behind(load, isolate) && !is_stuck(load, isolate) // SHIELD
} // SHIELD

pub fn line_stands(load: &PoolLoad) -> bool { // SHIELD
    load.isolates.iter().any(|l| is_behind(load, l)) && !load.live().any(|(_, l)| keeps_up(load, l)) // SHIELD
} // SHIELD

pub fn grow_due(load: &PoolLoad, shedding: bool) -> bool { // SHIELD
    !shedding && load.below_the_ceiling() && line_stands(load) // SHIELD
} // SHIELD

pub fn move_to(load: &PoolLoad, from: IsolateId) -> Option<IsolateId> { // SHIELD
    let here = load.isolates.get(from)?; // SHIELD
    let stuck = is_stuck(load, here); // SHIELD
    if !stuck && !is_behind(load, here) { // SHIELD
        return None;
    }
    load.live()
        .filter(|(id, l)| *id != from && !is_stuck(load, l)) // SHIELD
        .filter(|(_, l)| stuck || (keeps_up(load, l) && l.turns + 1 < here.turns)) // SHIELD
        .min_by_key(|(_, l)| l.turns)
        .map(|(id, _)| id)
}

pub fn is_awaited(load: &PoolLoad, id: IsolateId, shedding: bool) -> bool { // SHIELD
    !shedding // SHIELD
        && load // SHIELD
            .isolates // SHIELD
            .iter()
            .enumerate()
            .any(|(other, l)| other != id && l.turns > 1 && !keeps_up(load, l)) // SHIELD
} // SHIELD

pub fn is_kept(load: &PoolLoad, id: IsolateId, keeps_last: bool, shedding: bool) -> bool { // SHIELD
    let is_last = !load.live().any(|(other, l)| other != id && !is_stuck(load, l)); // SHIELD
    keeps_last && is_last || is_awaited(load, id, shedding) // SHIELD
} // SHIELD

pub fn needs_every_isolate(load: &PoolLoad) -> bool { // SHIELD
    let busy: u64 = load.live().map(|(_, l)| u64::from(l.busy_permille)).sum(); // SHIELD
    let others = load.live_count().saturating_sub(1) as u64; // SHIELD
    busy > others * 500 || load.live().any(|(_, l)| !keeps_up(load, l)) // SHIELD
}

pub fn place_cell(load: &PoolLoad) -> Placement {
    match load
        .live()
        .filter(|(_, l)| l.cells < load.limits.max_cells && !l.crowded) // SHIELD
        .max_by_key(|(id, l)| (l.cells, std::cmp::Reverse(*id)))
    {
        None => Placement::Grow,
        Some((id, _)) => Placement::Existing(id),
    }
}

pub fn crowded(cells: usize, full_with: usize, full_for_ms: u64) -> bool { // SHIELD
    cells * 2 > full_with && full_for_ms < CROWDED_MS // SHIELD
} // SHIELD

const CROWDED_MS: u64 = 10 * 60_000; // SHIELD

pub fn retire(load: &PoolLoad, shedding: bool) -> Option<IsolateId> { // SHIELD
    let live = load.live().count();
    if live == 0 || live <= load.limits.min_live {
        return None;
    }

    if !shedding && load.now_ms.saturating_sub(load.needed_ms) < load.limits.keep_ms { // SHIELD
        return None;
    }

    let turns: usize = load.live().map(|(_, l)| l.turns).sum();
    let remaining = live - 1;
    if turns > remaining.saturating_mul(load.limits.shrink_under) {
        return None;
    }

    load.live()
        .filter(|(_, l)| l.cells == 0 && l.sockets == 0) // SHIELD
        .min_by_key(|(id, l)| (l.requests, std::cmp::Reverse(*id)))
        .map(|(id, _)| id)
}

pub fn may_free(load: &IsolateLoad) -> bool {
    load.retiring && load.turns == 0 && load.requests == 0 && load.cells == 0
}

pub fn refresh(load: &PoolLoad, period_ms: u64, shedding: bool) -> Option<IsolateId> { // SHIELD
    if period_ms == 0 || shedding || load.limits.min_live == 0 {
        return None;
    }
    let live = load.live_count();
    if live == 0 || (live > load.limits.min_live && load.limits.keep_ms == 0) { // SHIELD
        return None;
    }
    if load.live().any(|(_, l)| l.turns > 0) {
        return None;
    }
    load.live()
        .filter(|(_, l)| { // SHIELD
            l.cells == 0 && l.sockets == 0 && load.now_ms.saturating_sub(l.started_ms) >= period_ms // SHIELD
        }) // SHIELD
        .min_by_key(|(id, l)| (l.started_ms, *id))
        .map(|(id, _)| id)
}

pub fn settle_due(baseline_bytes: u64, heap_bytes: u64) -> bool {
    let needed = SETTLE_MIN_GROWTH_BYTES.max(baseline_bytes / 4);
    heap_bytes > baseline_bytes.saturating_add(needed)
}

pub const SETTLE_MIN_GROWTH_BYTES: u64 = 8 << 20;
