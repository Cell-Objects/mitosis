// Lines that end in "SHIELD" are new or changed by Reactive Technologies LLC,
// Copyright 2026. What is new in them is under the PolyForm Shield License 1.0.0
// only: see LICENSE at the top of the repository. The other lines stay under the
// licenses that NOTICE and THIRD-PARTY-NOTICES.txt name.

use super::ActorRuntimeState; // SHIELD
use super::AlarmClaim; // SHIELD
use super::ExecutionTermination; // SHIELD
use super::Holds; // SHIELD
use super::IoContext; // SHIELD
use super::RuntimeClass; // SHIELD
use std::cell::Cell; // SHIELD
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::sync::Condvar; // SHIELD
use std::sync::Mutex;
use std::sync::OnceLock;
use std::sync::Weak;
use std::time::Duration;
use std::time::Instant;

pub(super) struct Allowance { // SHIELD
    limit_ms: Option<u32>, // SHIELD
    refills: bool, // SHIELD
    used: Mutex<Used>, // SHIELD
    cut: OnceLock<Cut>, // SHIELD
} // SHIELD

struct Used { // SHIELD
    cpu: Duration, // SHIELD
    until: Instant, // SHIELD
} // SHIELD

const REFILL: u32 = 10; // SHIELD

impl Allowance { // SHIELD
    pub(super) fn new(limit_ms: Option<u32>, refills: bool) -> Arc<Self> { // SHIELD
        Arc::new(Self {
            limit_ms,
            refills,
            used: Mutex::new(Used { // SHIELD
                cpu: Duration::ZERO, // SHIELD
                until: Instant::now(), // SHIELD
            }), // SHIELD
            cut: OnceLock::new(), // SHIELD
        }) // SHIELD
    } // SHIELD

    pub(super) fn is_limited(&self) -> bool { // SHIELD
        self.limit_ms.is_some() // SHIELD
    } // SHIELD

    fn begin(&self, now: Instant) -> Option<Duration> { // SHIELD
        let limit = Duration::from_millis(u64::from(self.limit_ms?)); // SHIELD
        let mut used = lock(&self.used); // SHIELD
        if self.refills { // SHIELD
            let idle = now.saturating_duration_since(used.until); // SHIELD
            used.cpu = used.cpu.saturating_sub(idle / REFILL); // SHIELD
        } // SHIELD
        used.until = now; // SHIELD
        Some(limit.saturating_sub(used.cpu)) // SHIELD
    } // SHIELD

    fn add(&self, cpu: Duration, until: Instant) { // SHIELD
        let mut used = lock(&self.used); // SHIELD
        used.cpu += cpu; // SHIELD
        used.until = until; // SHIELD
    } // SHIELD

    pub(super) fn used(&self) -> Duration { // SHIELD
        lock(&self.used).cpu // SHIELD
    } // SHIELD

    pub(super) fn restart(&self) { // SHIELD
        lock(&self.used).cpu = Duration::ZERO; // SHIELD
    } // SHIELD
} // SHIELD

pub(super) const RESET_MARK: &str = "__CELLOBJECTS_ACTOR_ABORT__:"; // SHIELD

pub(super) const ALARM_TIME: &str = "Alarm exceeded its allowed execution time"; // SHIELD

pub(super) const WORKER_MEMORY: &str = "Worker has exceeded memory limit."; // SHIELD

pub(crate) const STOPPING: &str = "the Durable Object is stopping"; // SHIELD

pub(super) fn stop_grace() -> Duration { // SHIELD
    static GRACE: OnceLock<Duration> = OnceLock::new(); // SHIELD
    *GRACE.get_or_init(|| { // SHIELD
        let deadline = crate::engine_api::operation_deadline_ms().unwrap_or(15_000); // SHIELD
        Duration::from_millis((deadline / 2).min(2000)) // SHIELD
    }) // SHIELD
} // SHIELD

#[derive(Clone, Debug)]
pub(super) enum Cut { // SHIELD
    Limit(u32), // SHIELD
    Memory, // SHIELD
    FullIsolate, // SHIELD
    Stop(Arc<str>), // SHIELD
    AlarmTime, // SHIELD
    Reset { // SHIELD
        reason: Arc<str>, // SHIELD
        mark: Arc<str>, // SHIELD
        own: bool, // SHIELD
    }, // SHIELD
    RunOver, // SHIELD
} // SHIELD

impl Cut { // SHIELD
    pub(super) fn error(&self, cell: Option<&str>) -> anyhow::Error { // SHIELD
        match self { // SHIELD
            Cut::Limit(_) => { // SHIELD
                anyhow::Error::new(crate::engine_api::CpuLimitExceeded(self.message(cell))) // SHIELD
            } // SHIELD
            Cut::Memory => { // SHIELD
                anyhow::Error::new(crate::engine_api::MemoryLimitExceeded(self.message(cell))) // SHIELD
            } // SHIELD
            Cut::Stop(reason) => anyhow::anyhow!("{RESET_MARK}{reason}"), // SHIELD
            Cut::FullIsolate if cell.is_some() => anyhow::anyhow!("{RESET_MARK}{}", self.message(cell)), // SHIELD
            Cut::FullIsolate => anyhow::anyhow!(self.message(cell)), // SHIELD
            Cut::AlarmTime => anyhow::anyhow!("{RESET_MARK}{ALARM_TIME}"), // SHIELD
            Cut::Reset { reason, mark, .. } => anyhow::anyhow!("{mark}{reason}"), // SHIELD
            Cut::RunOver => anyhow::anyhow!(self.message(cell)), // SHIELD
        } // SHIELD
    } // SHIELD

    pub(super) fn counts(&self, scope: &str) -> bool { // SHIELD
        match self { // SHIELD
            Cut::Limit(_) | Cut::Memory | Cut::AlarmTime | Cut::Reset { own: true, .. } => { // SHIELD
                !super::runtime_supplies(scope) // SHIELD
            } // SHIELD
            Cut::Stop(_) | Cut::FullIsolate | Cut::Reset { own: false, .. } | Cut::RunOver => false, // SHIELD
        } // SHIELD
    } // SHIELD

    pub(super) fn message(&self, cell: Option<&str>) -> String { // SHIELD
        let shared = cell.and_then(RuntimeClass::of).and_then(RuntimeClass::title); // SHIELD
        match self { // SHIELD
            Cut::Limit(_) if let Some(what) = shared => { // SHIELD
                format!("{what} exceeded its CPU time limit and was reset.") // SHIELD
            } // SHIELD
            Cut::Limit(limit_ms) => format!("Worker exceeded CPU limit of {limit_ms} ms"), // SHIELD
            Cut::Memory if let Some(what) = shared => { // SHIELD
                format!("{what}'s isolate exceeded its memory limit and was reset.") // SHIELD
            } // SHIELD
            Cut::Memory if cell.is_some() => { // SHIELD
                "Durable Object's isolate exceeded its memory limit and was reset.".to_string() // SHIELD
            } // SHIELD
            Cut::Memory => WORKER_MEMORY.to_string(), // SHIELD
            Cut::FullIsolate if cell.is_some() => { // SHIELD
                format!("{} All objects in it share the memory.", Cut::Memory.message(cell)) // SHIELD
            } // SHIELD
            Cut::FullIsolate => format!("{WORKER_MEMORY} All requests in its isolate share the memory."), // SHIELD
            Cut::AlarmTime => ALARM_TIME.to_string(), // SHIELD
            Cut::Stop(reason) | Cut::Reset { reason, .. } => reason.to_string(), // SHIELD
            Cut::RunOver => "the workflow's run is over".to_string(), // SHIELD
        } // SHIELD
    } // SHIELD
} // SHIELD

pub struct Instance { // SHIELD
    pub(super) scope: String, // SHIELD
    pub(super) id: u64, // SHIELD
    pub(super) allowance: Arc<Allowance>, // SHIELD
    pub(super) calls_made: Arc<Mutex<super::CallsMade>>, // SHIELD
    cut: OnceLock<Cut>, // SHIELD
    ended: AtomicBool, // SHIELD
    unended: AtomicBool, // SHIELD
    pub(super) alarm: Mutex<Option<Arc<AlarmClaim>>>, // SHIELD
    stopping: AtomicBool, // SHIELD
    alarm_time: Mutex<Weak<Deadline>>, // SHIELD
    home: Weak<crate::pool::Slot>, // SHIELD
} // SHIELD

impl Instance { // SHIELD
    pub(super) fn cut(&self) -> Option<&Cut> { // SHIELD
        self.cut.get() // SHIELD
    } // SHIELD

    pub(super) fn id(&self) -> u64 { // SHIELD
        self.id
    }

    pub(super) fn begin_end(&self, state: &ActorRuntimeState) -> bool { // SHIELD
        let first = !self.ended.swap(true, Ordering::SeqCst); // SHIELD
        if first { // SHIELD
            self.count_out(state); // SHIELD
        } // SHIELD
        first // SHIELD
    } // SHIELD

    fn mark(&self, state: &ActorRuntimeState, cut: Cut) -> bool { // SHIELD
        if self.cut.set(cut).is_err() { // SHIELD
            return false;
        }
        if !self.ended.load(Ordering::SeqCst) { // SHIELD
            self.unended.store(true, Ordering::SeqCst); // SHIELD
            state.turns.closed.fetch_add(1, Ordering::SeqCst); // SHIELD
            if self.ended.load(Ordering::SeqCst) { // SHIELD
                self.count_out(state); // SHIELD
            } // SHIELD
        } // SHIELD
        true // SHIELD
    } // SHIELD

    fn count_out(&self, state: &ActorRuntimeState) { // SHIELD
        if self.unended.swap(false, Ordering::SeqCst) { // SHIELD
            state.turns.closed.fetch_sub(1, Ordering::SeqCst); // SHIELD
        }
    }

    pub(super) fn ended(&self) -> bool { // SHIELD
        self.ended.load(Ordering::SeqCst) // SHIELD
    } // SHIELD

    pub(super) fn is_stopping(&self) -> bool { // SHIELD
        self.stopping.load(Ordering::Acquire) // SHIELD
    } // SHIELD

    pub(super) fn alarm_time_left_ms(&self) -> Option<f64> { // SHIELD
        let deadline = lock(&self.alarm_time).upgrade()?; // SHIELD
        Some(deadline.at_ms - stopwatch_ms()) // SHIELD
    } // SHIELD

    pub(super) fn told_to_stop(&self) { // SHIELD
        self.stopping.store(true, Ordering::Release); // SHIELD
    }
}

static EVERY_OBJECT_STOPS: AtomicBool = AtomicBool::new(false); // SHIELD

pub fn every_object_stops() { // SHIELD
    EVERY_OBJECT_STOPS.store(true, Ordering::Release); // SHIELD
}

static STOPS: Mutex<BTreeSet<String>> = Mutex::new(BTreeSet::new()); // SHIELD

pub fn object_stops(scope: &str) { // SHIELD
    lock(&STOPS).insert(scope.to_string()); // SHIELD
}

pub(super) fn is_named_to_stop(scope: &str) -> bool { // SHIELD
    EVERY_OBJECT_STOPS.load(Ordering::Acquire) || lock(&STOPS).contains(scope) // SHIELD
} // SHIELD

pub fn object_is_closed(scope: &str) { // SHIELD
    lock(&STOPS).remove(scope); // SHIELD
} // SHIELD

struct Running { // SHIELD
    clock: Option<TargetThreadCpuClock>, // SHIELD
    allowance: Arc<Allowance>, // SHIELD
    instance: Option<Arc<Instance>>, // SHIELD
    left: Option<Duration>, // SHIELD
    counted_cpu: Option<u64>, // SHIELD
    counted_at: Instant, // SHIELD
    cut: Option<Cut>, // SHIELD
    cut_from: Option<(Option<u64>, Instant)>, // SHIELD
    cut_waits: bool, // SHIELD
} // SHIELD

impl Running { // SHIELD
    fn went_on(&self) -> Duration { // SHIELD
        let Some((cpu, at)) = self.cut_from else { // SHIELD
            return Duration::ZERO; // SHIELD
        }; // SHIELD
        cpu.zip(self.clock.and_then(TargetThreadCpuClock::nanos)) // SHIELD
            .map(|(before, now)| Duration::from_nanos(now.saturating_sub(before))) // SHIELD
            .unwrap_or_else(|| at.elapsed()) // SHIELD
    } // SHIELD

    fn since_counted(&self) -> Duration { // SHIELD
        self.counted_cpu // SHIELD
            .zip(self.clock.and_then(TargetThreadCpuClock::nanos)) // SHIELD
            .map(|(before, now)| Duration::from_nanos(now.saturating_sub(before))) // SHIELD
            .unwrap_or_else(|| self.counted_at.elapsed()) // SHIELD
    } // SHIELD

    fn count(&mut self) -> Duration { // SHIELD
        let spent = self.since_counted(); // SHIELD
        self.counted_cpu = self // SHIELD
            .counted_cpu // SHIELD
            .map(|before| before + spent.as_nanos() as u64); // SHIELD
        self.counted_at = Instant::now(); // SHIELD
        self.allowance.add(spent, self.counted_at); // SHIELD
        self.left = self.left.map(|left| left.saturating_sub(spent)); // SHIELD
        spent // SHIELD
    }
}

#[derive(Default)]
pub(super) struct Turns { // SHIELD
    isolate: OnceLock<v8::IsolateHandle>, // SHIELD
    running: Mutex<Option<Running>>, // SHIELD
    cut: AtomicBool, // SHIELD
    closed: AtomicUsize, // SHIELD
    last: Mutex<Option<Last>>, // SHIELD
    instances: Mutex<HashMap<String, Arc<Instance>>>, // SHIELD
    given_up: AtomicBool, // SHIELD
    filled_by: Mutex<Weak<Instance>>, // SHIELD
    held: Mutex<Holds>, // SHIELD
    events: AtomicUsize, // SHIELD
    told: Mutex<HashMap<u64, usize>>, // SHIELD
} // SHIELD

struct Last { // SHIELD
    event: Option<Arc<IoContext>>, // SHIELD
    timers: usize, // SHIELD
    refused: HashMap<u64, usize>, // SHIELD
} // SHIELD

pub(super) struct Held(Arc<ActorRuntimeState>); // SHIELD

impl Held { // SHIELD
    pub(super) fn by_an_event(state: Arc<ActorRuntimeState>) -> Self { // SHIELD
        state.turns.events.fetch_add(1, Ordering::SeqCst); // SHIELD
        Self(state) // SHIELD
    } // SHIELD
} // SHIELD

impl std::ops::Deref for Held { // SHIELD
    type Target = Arc<ActorRuntimeState>; // SHIELD
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl Drop for Held { // SHIELD
    fn drop(&mut self) {
        self.0.turns.events.fetch_sub(1, Ordering::SeqCst); // SHIELD
    }
}

thread_local! {
    static CUT: Cell<*const AtomicBool> = const { Cell::new(std::ptr::null()) }; // SHIELD
} // SHIELD

pub(super) struct Turn<'a> { // SHIELD
    state: &'a Arc<ActorRuntimeState>, // SHIELD
    outer: *const AtomicBool, // SHIELD
} // SHIELD

impl Turn<'_> { // SHIELD
    pub(super) fn end(self, tc: &mut v8::PinScope) { // SHIELD
        let cut = |running: &Running| running.cut.is_some(); // SHIELD
        let cut = lock(&self.state.turns.running).as_ref().is_some_and(cut); // SHIELD
        let exits = lock(&self.state.termination).is_some(); // SHIELD
        if cut || exits { // SHIELD
            super::take_cut(tc, self.state); // SHIELD
        } // SHIELD
        if cut { // SHIELD
            super::after_cut(tc, |_| {}); // SHIELD
        } else if exits { // SHIELD
            super::watch_what_follows(tc, |_| ()); // SHIELD
        } // SHIELD
    } // SHIELD
} // SHIELD

impl Drop for Turn<'_> { // SHIELD
    fn drop(&mut self) {
        let cut = leave(self.state); // SHIELD
        let ended = lock(&self.state.termination).take(); // SHIELD
        if cut || ended.is_some() { // SHIELD
            if let Some(isolate) = self.state.turns.isolate.get() { // SHIELD
                isolate.cancel_terminate_execution(); // SHIELD
            } // SHIELD
        } // SHIELD
        CUT.set(self.outer); // SHIELD
        self.state.tcp.end_turn(); // SHIELD
    } // SHIELD
} // SHIELD

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> { // SHIELD
    mutex // SHIELD
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

pub(super) fn enter(state: &Arc<ActorRuntimeState>) -> Turn<'_> { // SHIELD
    lock(&state.turns.told).clear(); // SHIELD
    Turn { // SHIELD
        state, // SHIELD
        outer: CUT.replace(&state.turns.cut), // SHIELD
    } // SHIELD
} // SHIELD

pub(super) fn charge(state: &Arc<ActorRuntimeState>, context: &IoContext) { // SHIELD
    charge_to(state, context.allowance.clone(), context.instance.clone()); // SHIELD
} // SHIELD

const LAST_TURN_MS: u32 = 100; // SHIELD

const OTHERS_MS: u32 = 10_000; // SHIELD

pub(super) fn charge_others(state: &Arc<ActorRuntimeState>) { // SHIELD
    let limit = state.resource_limits.and_then(|limits| limits.cpu_ms); // SHIELD
    let ms = limit.map_or(OTHERS_MS, |limit| limit.min(OTHERS_MS)); // SHIELD
    charge_to(state, Allowance::new(Some(ms), false), None); // SHIELD
} // SHIELD

const MOST_REFUSED: usize = 10_000; // SHIELD

pub(super) struct LastTurn<'a> { // SHIELD
    state: &'a Arc<ActorRuntimeState>, // SHIELD
    _turn: Turn<'a>, // SHIELD
} // SHIELD

impl<'a> LastTurn<'a> { // SHIELD
    pub(super) fn enter(state: &'a Arc<ActorRuntimeState>, event: Option<&Arc<IoContext>>) -> Self { // SHIELD
        let turn = enter(state); // SHIELD
        match event.map(|event| &event.instance) { // SHIELD
            None => charge_others(state), // SHIELD
            Some(Some(instance)) if instance.cut().is_none() => { // SHIELD
                charge_to(state, Allowance::new(Some(stop_grace().as_millis() as u32), false), None); // SHIELD
            } // SHIELD
            Some(_) => charge_to(state, Allowance::new(Some(LAST_TURN_MS), false), None), // SHIELD
        } // SHIELD
        *lock(&state.turns.last) = Some(Last { event: event.cloned(), timers: 0, refused: HashMap::new() }); // SHIELD
        state.turns.closed.fetch_add(1, Ordering::SeqCst); // SHIELD
        Self { state, _turn: turn } // SHIELD
    } // SHIELD
} // SHIELD

impl Drop for LastTurn<'_> { // SHIELD
    fn drop(&mut self) {
        self.state.turns.closed.fetch_sub(1, Ordering::SeqCst); // SHIELD
        let ended = lock(&self.state.turns.last).take(); // SHIELD
        drop(ended); // SHIELD
    } // SHIELD
} // SHIELD

fn charge_to( // SHIELD
    state: &Arc<ActorRuntimeState>, // SHIELD
    allowance: Arc<Allowance>, // SHIELD
    instance: Option<Arc<Instance>>, // SHIELD
) { // SHIELD
    let now = Instant::now();
    let left = allowance.begin(now); // SHIELD
    let clock = TargetThreadCpuClock::current(); // SHIELD
    let mut running = Running { // SHIELD
        clock, // SHIELD
        allowance, // SHIELD
        instance, // SHIELD
        left, // SHIELD
        counted_cpu: left.and(clock).and_then(TargetThreadCpuClock::nanos), // SHIELD
        counted_at: now, // SHIELD
        cut: None, // SHIELD
        cut_from: None, // SHIELD
        cut_waits: false, // SHIELD
    }; // SHIELD
    let mut until = left.map(|left| now + left); // SHIELD
    { // SHIELD
        let mut slot = lock(&state.turns.running); // SHIELD
        let cut = running.instance.as_ref().and_then(|instance| instance.cut()); // SHIELD
        let cut = cut.or_else(|| running.allowance.cut.get()).cloned(); // SHIELD
        if let Some(cut) = cut.or_else(|| is_given_up(state).then_some(Cut::FullIsolate)) { // SHIELD
            fire(state, &mut running, cut); // SHIELD
            until = Some(now + AGAIN); // SHIELD
        } // SHIELD
        *slot = Some(running); // SHIELD
    } // SHIELD
    if let Some(until) = until { // SHIELD
        Watcher::get().look_by(until); // SHIELD
    } // SHIELD
} // SHIELD

pub(super) fn restart(state: &ActorRuntimeState) { // SHIELD
    if let Some(running) = lock(&state.turns.running).as_mut() { // SHIELD
        running.count(); // SHIELD
        running.allowance.restart(); // SHIELD
        running.left = running.allowance.begin(running.counted_at); // SHIELD
    } // SHIELD
} // SHIELD

pub(super) fn cut(state: &ActorRuntimeState) -> Option<Cut> { // SHIELD
    take_count(lock(&state.turns.running).as_mut()?, false) // SHIELD
} // SHIELD

pub(super) fn runs(state: &ActorRuntimeState, instance: &Arc<Instance>) -> bool { // SHIELD
    let running = lock(&state.turns.running); // SHIELD
    let running = running // SHIELD
        .as_ref() // SHIELD
        .and_then(|running| running.instance.as_ref()); // SHIELD
    running.is_some_and(|it| Arc::ptr_eq(it, instance)) // SHIELD
} // SHIELD

pub(super) fn finish(state: &ActorRuntimeState) -> Option<Cut> { // SHIELD
    let mut slot = lock(&state.turns.running); // SHIELD
    let cut = take_count(slot.as_mut()?, true); // SHIELD
    if cut.is_none() { // SHIELD
        *slot = None; // SHIELD
    } // SHIELD
    cut // SHIELD
} // SHIELD

fn take_count(running: &mut Running, last: bool) -> Option<Cut> { // SHIELD
    if running.cut.is_some() { // SHIELD
        running.count(); // SHIELD
    } else { // SHIELD
        let left = running.left?; // SHIELD
        if (last || running.counted_at.elapsed() > left) && running.count() > left { // SHIELD
            running.cut = running.allowance.limit_ms.map(Cut::Limit); // SHIELD
        } // SHIELD
    } // SHIELD
    running.cut.clone() // SHIELD
} // SHIELD

pub(super) fn leave(state: &ActorRuntimeState) -> bool { // SHIELD
    let running = lock(&state.turns.running).take(); // SHIELD
    state.turns.cut.store(false, Ordering::Relaxed); // SHIELD
    running.is_some_and(|running| running.cut.is_some()) // SHIELD
} // SHIELD

fn fire(state: &ActorRuntimeState, running: &mut Running, cut: Cut) { // SHIELD
    let mut termination = lock(&state.termination); // SHIELD
    if termination.is_none() {
        *termination = Some(ExecutionTermination {
            error: cut.message(None), // SHIELD
            actor_scope: None,
            context_id: None,
        });
    }
    drop(termination);
    running.cut = Some(cut); // SHIELD
    running.cut_from.get_or_insert_with(|| (running.clock.and_then(TargetThreadCpuClock::nanos), Instant::now())); // SHIELD
    state.turns.cut.store(true, Ordering::Relaxed); // SHIELD
    if running.cut_waits && running.went_on() < HOST_MAY_GO_ON { // SHIELD
        return; // SHIELD
    } // SHIELD
    if let Some(isolate) = state.turns.isolate.get() { // SHIELD
        isolate.terminate_execution(); // SHIELD
    } // SHIELD
} // SHIELD

const HOST_MAY_GO_ON: Duration = Duration::from_secs(1); // SHIELD

pub(super) fn cut_waits<'s, T>( // SHIELD
    tc: &mut v8::PinScope<'s, '_>,
    state: &ActorRuntimeState, // SHIELD
    work: impl FnOnce(&mut v8::PinScope<'s, '_>) -> T, // SHIELD
) -> T { // SHIELD
    let outer = lock(&state.turns.running).as_mut().map(|running| { // SHIELD
        if running.cut.is_some() && !running.cut_waits { // SHIELD
            tc.cancel_terminate_execution(); // SHIELD
            running.cut_from = None; // SHIELD
        } // SHIELD
        std::mem::replace(&mut running.cut_waits, true) // SHIELD
    }); // SHIELD
    let done = work(tc); // SHIELD
    if let (Some(outer), Some(running)) = (outer, lock(&state.turns.running).as_mut()) { // SHIELD
        running.cut_waits = outer; // SHIELD
        if !outer && running.cut.is_some() { // SHIELD
            tc.terminate_execution();
        }
    }
    done
}

pub(super) fn out_of_memory(state: &ActorRuntimeState, loading: bool, holds: Holds) { // SHIELD
    let Ok(mut slot) = state.turns.running.try_lock() else { // SHIELD
        return;
    };
    if let Some(running) = slot.as_mut() { // SHIELD
        if running.cut.is_none() { // SHIELD
            *lock(&state.turns.held) = holds; // SHIELD
            fire(state, running, Cut::Memory); // SHIELD
        } // SHIELD
        drop(slot); // SHIELD
        Watcher::get().look_by(Instant::now() + AGAIN); // SHIELD
    } else if loading { // SHIELD
        *lock(&state.termination) = Some(ExecutionTermination { // SHIELD
            error: Cut::Memory.message(None), // SHIELD
            actor_scope: None,
            context_id: None,
        });
        if let Some(isolate) = state.turns.isolate.get() { // SHIELD
            isolate.terminate_execution(); // SHIELD
        } // SHIELD
    } // SHIELD
} // SHIELD

pub(super) fn end_engine_for_memory(state: &ActorRuntimeState, limit: usize, holds: usize) -> ! { // SHIELD
    let running = state.turns.running.try_lock().ok(); // SHIELD
    end_engine(state, running.as_ref().and_then(|running| running.as_ref()), Bound::Memory { limit, holds }) // SHIELD
} // SHIELD

pub(super) fn fills_the_isolate(state: &ActorRuntimeState) { // SHIELD
    let running = state.turns.running.try_lock().ok(); // SHIELD
    let instance = running.as_ref().and_then(|running| running.as_ref()?.instance.as_ref()); // SHIELD
    *lock(&state.turns.filled_by) = instance.map(Arc::downgrade).unwrap_or_default(); // SHIELD
} // SHIELD

pub(super) fn give_up(state: &Arc<ActorRuntimeState>, holds: Holds) { // SHIELD
    *lock(&state.turns.held) = holds; // SHIELD
    state.turns.given_up.store(true, Ordering::SeqCst); // SHIELD
    let filled_by = lock(&state.turns.filled_by).upgrade(); // SHIELD
    let instances: Vec<_> = lock(&state.turns.instances).values().cloned().collect(); // SHIELD
    for instance in &instances { // SHIELD
        let filled = filled_by.as_ref().is_some_and(|it| Arc::ptr_eq(it, instance)); // SHIELD
        end_from_outside(state, instance, if filled { Cut::Memory } else { Cut::FullIsolate }); // SHIELD
    } // SHIELD
    let contexts: Vec<_> = lock(&state.io_contexts).values().filter_map(Weak::upgrade).collect(); // SHIELD
    for context in contexts { // SHIELD
        context.handed_wake.notify_one(); // SHIELD
    } // SHIELD
} // SHIELD

pub(super) fn held(state: &ActorRuntimeState) -> Holds { // SHIELD
    *lock(&state.turns.held) // SHIELD
} // SHIELD

pub(super) fn is_given_up(state: &ActorRuntimeState) -> bool { // SHIELD
    state.turns.given_up.load(Ordering::SeqCst) // SHIELD
} // SHIELD

pub(super) fn has_events(state: &ActorRuntimeState) -> bool { // SHIELD
    state.turns.events.load(Ordering::SeqCst) != 0 // SHIELD
} // SHIELD

pub(super) fn open_scopes(state: &ActorRuntimeState) -> Vec<String> { // SHIELD
    lock(&state.turns.instances).keys().cloned().collect() // SHIELD
}

const MAY_GO_ON: Duration = Duration::from_secs(120); // SHIELD

fn may_go_on() -> Duration { // SHIELD
    #[cfg(debug_assertions)]
    {
        static SHORTER: OnceLock<Option<Duration>> = OnceLock::new(); // SHIELD
        let shorter = SHORTER.get_or_init(|| { // SHIELD
            let ms = std::env::var("CELLOBJECTS_TEST_MAY_GO_ON_MS").ok()?.parse().ok()?; // SHIELD
            Some(Duration::from_millis(ms)) // SHIELD
        }); // SHIELD
        if let Some(shorter) = shorter { // SHIELD
            return *shorter; // SHIELD
        } // SHIELD
    } // SHIELD
    MAY_GO_ON // SHIELD
} // SHIELD

enum Bound { // SHIELD
    Memory { limit: usize, holds: usize }, // SHIELD
    Time(Duration), // SHIELD
} // SHIELD

fn end_engine(state: &ActorRuntimeState, running: Option<&Running>, bound: Bound) -> ! { // SHIELD
    let cut = running.and_then(|running| running.cut.as_ref()); // SHIELD
    let cell = running.and_then(|running| running.instance.as_ref()).map_or("", |instance| &instance.scope); // SHIELD
    let class = cell.split_once(':').map_or("", |(class, _)| class); // SHIELD
    let megabytes = |bytes: usize| bytes / (1024 * 1024); // SHIELD
    let (limit_mb, holds_mb, went_on_ms) = match bound { // SHIELD
        Bound::Memory { limit, holds } => (Some(megabytes(limit)), Some(megabytes(holds)), None), // SHIELD
        Bound::Time(went_on) => (None, None, Some(went_on.as_millis() as u64)), // SHIELD
    }; // SHIELD
    let limit_ms = match cut { // SHIELD
        Some(Cut::Limit(limit_ms)) => Some(*limit_ms), // SHIELD
        _ => None, // SHIELD
    }; // SHIELD
    let cause = cut.map(|cut| cut.message(Some(cell).filter(|cell| !cell.is_empty()))).unwrap_or_default(); // SHIELD
    tracing::error!(event = "engine_ends_itself", script = %state.script_name, class = %class, cell = %cell, limit_mb, holds_mb, limit_ms, went_on_ms, cause, "code that was ended goes on, and only the end of the engine stops it"); // SHIELD
    unsafe { libc::_exit(1) } // SHIELD
} // SHIELD

pub(crate) fn uninterrupted<T>(statements: impl FnOnce() -> T) -> T { // SHIELD
    struct Restore(*const AtomicBool); // SHIELD
    impl Drop for Restore { // SHIELD
        fn drop(&mut self) {
            CUT.set(self.0); // SHIELD
        } // SHIELD
    } // SHIELD
    let _restore = Restore(CUT.replace(std::ptr::null())); // SHIELD
    statements() // SHIELD
} // SHIELD

pub(super) fn is_cut() -> bool { // SHIELD
    let flag = CUT.get(); // SHIELD
    !flag.is_null() && unsafe { &*flag }.load(Ordering::Relaxed) // SHIELD
} // SHIELD

const STEPS: std::ffi::c_int = 1000; // SHIELD

pub(crate) fn watch_statements(connection: &rusqlite::Connection) { // SHIELD
    extern "C" fn cut(_: *mut std::ffi::c_void) -> std::ffi::c_int { // SHIELD
        std::ffi::c_int::from(is_cut()) // SHIELD
    } // SHIELD
    unsafe { // SHIELD
        rusqlite::ffi::sqlite3_progress_handler(
            connection.handle(),
            STEPS,
            Some(cut),
            std::ptr::null_mut(),
        );
    }
}

pub(super) fn instance( // SHIELD
    state: &ActorRuntimeState, // SHIELD
    scope: &str, // SHIELD
    limit_ms: impl FnOnce() -> Option<u32>, // SHIELD
) -> Arc<Instance> { // SHIELD
    let mut instances = lock(&state.turns.instances); // SHIELD
    if let Some(instance) = instances.get(scope) { // SHIELD
        return instance.clone(); // SHIELD
    } // SHIELD
    static NEXT_ID: AtomicU64 = AtomicU64::new(1);
    let id = NEXT_ID.fetch_add(1, Ordering::Relaxed); // SHIELD
    let instance = Arc::new(Instance { // SHIELD
        scope: scope.to_string(),
        id,
        allowance: Allowance::new(limit_ms(), true), // SHIELD
        calls_made: Arc::new(Mutex::new(super::CallsMade::of_object(id))), // SHIELD
        cut: OnceLock::new(), // SHIELD
        ended: AtomicBool::new(false), // SHIELD
        unended: AtomicBool::new(false), // SHIELD
        alarm: Mutex::new(None), // SHIELD
        stopping: AtomicBool::new(false), // SHIELD
        alarm_time: Mutex::new(Weak::new()), // SHIELD
        home: crate::pool::current_slot().map_or_else(Weak::new, |slot| Arc::downgrade(&slot)), // SHIELD
    }); // SHIELD
    instances.insert(scope.to_string(), instance.clone()); // SHIELD
    instance // SHIELD
} // SHIELD

pub(super) fn open_instance(state: &ActorRuntimeState, scope: &str) -> Option<Arc<Instance>> { // SHIELD
    lock(&state.turns.instances).get(scope).cloned() // SHIELD
}

pub(super) fn forget(state: &ActorRuntimeState, instance: &Arc<Instance>) { // SHIELD
    let mut instances = lock(&state.turns.instances); // SHIELD
    if instances // SHIELD
        .get(&instance.scope) // SHIELD
        .is_some_and(|open| Arc::ptr_eq(open, instance)) // SHIELD
    { // SHIELD
        instances.remove(&instance.scope); // SHIELD
    }
}

#[derive(Clone)]
pub struct IsolateTurns(pub(super) Weak<ActorRuntimeState>); // SHIELD

impl IsolateTurns { // SHIELD

    pub(crate) fn reset(&self, scope: &str, reason: &str) { // SHIELD
        let (reason, mark) = (reason.into(), RESET_MARK.into()); // SHIELD
        self.end(scope, Cut::Reset { reason, mark, own: false }); // SHIELD
    } // SHIELD

    pub(super) fn end(&self, scope: &str, cut: Cut) { // SHIELD
        if let Some(state) = self.0.upgrade() { // SHIELD
            if let Some(instance) = open_instance(&state, scope) { // SHIELD
                end_from_outside(&state, &instance, cut); // SHIELD
            } // SHIELD
        } // SHIELD
    } // SHIELD

    pub(super) fn end_soon(&self, scope: &str, cut: Cut) { // SHIELD
        if let Some(state) = self.0.upgrade() { // SHIELD
            if let Some(instance) = open_instance(&state, scope) { // SHIELD
                schedule(&state, Arc::downgrade(&instance), stop_grace(), Action::End(cut)); // SHIELD
            } // SHIELD
        } // SHIELD
    } // SHIELD

} // SHIELD

fn end_from_outside(state: &Arc<ActorRuntimeState>, instance: &Arc<Instance>, cut: Cut) { // SHIELD
    let first = { // SHIELD
        let mut running = lock(&state.turns.running); // SHIELD
        let first = instance.mark(state, cut); // SHIELD
        if first { // SHIELD
            schedule( // SHIELD
                state, // SHIELD
                Arc::downgrade(instance), // SHIELD
                stop_grace(), // SHIELD
                Action::Report { // SHIELD
                    since_ms: stopwatch_ms(), // SHIELD
                }, // SHIELD
            ); // SHIELD
        } // SHIELD
        let cut = instance.cut().expect("just set").clone(); // SHIELD
        let ours = running.as_mut().filter(|it| it.cut.is_none()).filter(|it| { // SHIELD
            it.instance // SHIELD
                .as_ref() // SHIELD
                .is_some_and(|it| Arc::ptr_eq(it, instance)) // SHIELD
        }); // SHIELD
        if let Some(running) = ours { // SHIELD
            fire(state, running, cut); // SHIELD
            Watcher::get().look_by(Instant::now() + AGAIN); // SHIELD
        } // SHIELD
        first // SHIELD
    }; // SHIELD
    wake_events(state, instance); // SHIELD
    if first { // SHIELD
        queue_end(instance); // SHIELD
    } // SHIELD
} // SHIELD

fn queue_end(instance: &Instance) { // SHIELD
    let Some(slot) = instance.home.upgrade() else { // SHIELD
        return; // SHIELD
    }; // SHIELD
    let scope = instance.scope.clone(); // SHIELD
    drop(crate::asyncrt::spawn(async move { slot.end_cut_instance(&scope).await })); // SHIELD
} // SHIELD

fn end_turns(state: &ActorRuntimeState, allowance: &Arc<Allowance>, cut: Cut) { // SHIELD
    let mut running = lock(&state.turns.running); // SHIELD
    let _ = allowance.cut.set(cut.clone()); // SHIELD
    let ours = running.as_mut().filter(|it| it.cut.is_none() && Arc::ptr_eq(&it.allowance, allowance)); // SHIELD
    if let Some(running) = ours { // SHIELD
        fire(state, running, cut); // SHIELD
        Watcher::get().look_by(Instant::now() + AGAIN); // SHIELD
    } // SHIELD
} // SHIELD

pub(super) fn stopwatch_ms() -> f64 { // SHIELD
    static BEGAN: OnceLock<Instant> = OnceLock::new(); // SHIELD
    crate::fleet_clock::boottime_ms() // SHIELD
        .unwrap_or_else(|| BEGAN.get_or_init(Instant::now).elapsed().as_secs_f64() * 1000.0) // SHIELD
} // SHIELD

const LOOK_AT_LEAST: Duration = Duration::from_secs(60); // SHIELD

enum Action { // SHIELD
    End(Cut), // SHIELD
    Report { since_ms: f64 }, // SHIELD
    EndTurns(Weak<Allowance>, Cut), // SHIELD
} // SHIELD

pub(super) struct Deadline { // SHIELD
    at_ms: f64, // SHIELD
    state: Weak<ActorRuntimeState>, // SHIELD
    instance: Weak<Instance>, // SHIELD
    action: Action,
    armed: AtomicBool, // SHIELD
    id: u64, // SHIELD
} // SHIELD

impl Deadline { // SHIELD
    fn fire(&self) { // SHIELD
        let Some(state) = self.state.upgrade() else { // SHIELD
            return; // SHIELD
        }; // SHIELD
        match (&self.action, self.instance.upgrade()) { // SHIELD
            (Action::End(cut), Some(instance)) => { // SHIELD
                end_from_outside(&state, &instance, cut.clone()); // SHIELD
                super::facet_runs::end_with(&instance); // SHIELD
            } // SHIELD
            (Action::Report { since_ms }, Some(instance)) => { // SHIELD
                report_not_ended(&state, &instance, *since_ms); // SHIELD
                super::facet_runs::end_with(&instance); // SHIELD
            } // SHIELD
            (Action::EndTurns(allowance, cut), _) => { // SHIELD
                if let Some(allowance) = allowance.upgrade() { // SHIELD
                    end_turns(&state, &allowance, cut.clone()); // SHIELD
                } // SHIELD
            } // SHIELD
            (Action::End(_) | Action::Report { .. }, None) => {} // SHIELD
        } // SHIELD
    } // SHIELD

    fn passed(&self) -> bool { // SHIELD
        stopwatch_ms() >= self.at_ms // SHIELD
    } // SHIELD

    fn fire_now(&self) { // SHIELD
        if self.armed.swap(false, Ordering::AcqRel) { // SHIELD
            self.fire(); // SHIELD
        } // SHIELD
    } // SHIELD
} // SHIELD

pub(super) struct Armed(Arc<Deadline>); // SHIELD

impl Armed { // SHIELD
} // SHIELD

impl Drop for Armed { // SHIELD
    fn drop(&mut self) {
        self.0.armed.store(false, Ordering::Release); // SHIELD
        lock(&Watcher::get().deadlines).remove(&self.0.id); // SHIELD
    } // SHIELD
} // SHIELD

pub(super) fn arm_alarm_time( // SHIELD
    state: &Arc<ActorRuntimeState>, // SHIELD
    instance: &Arc<Instance>, // SHIELD
    time: Duration, // SHIELD
) -> Armed { // SHIELD
    let deadline = schedule(state, Arc::downgrade(instance), time, Action::End(Cut::AlarmTime)); // SHIELD
    *lock(&instance.alarm_time) = Arc::downgrade(&deadline); // SHIELD
    Armed(deadline) // SHIELD
} // SHIELD

fn schedule( // SHIELD
    state: &Arc<ActorRuntimeState>, // SHIELD
    instance: Weak<Instance>, // SHIELD
    after: Duration, // SHIELD
    action: Action,
) -> Arc<Deadline> { // SHIELD
    static NEXT_ID: AtomicU64 = AtomicU64::new(1);
    let id = NEXT_ID.fetch_add(1, Ordering::Relaxed); // SHIELD
    let deadline = Arc::new(Deadline { // SHIELD
        id, // SHIELD
        at_ms: stopwatch_ms() + after.as_secs_f64() * 1000.0, // SHIELD
        state: Arc::downgrade(state), // SHIELD
        instance, // SHIELD
        action, // SHIELD
        armed: AtomicBool::new(true), // SHIELD
    }); // SHIELD
    let watcher = Watcher::get(); // SHIELD
    lock(&watcher.deadlines).insert(id, deadline.clone()); // SHIELD
    watcher.look_by(Instant::now() + after.min(LOOK_AT_LEAST)); // SHIELD
    deadline // SHIELD
}

#[derive(Clone, Default)]
pub(super) struct EventEnd { // SHIELD
    state: Weak<ActorRuntimeState>, // SHIELD
    instance: Weak<Instance>, // SHIELD
    loaded: Weak<Allowance>, // SHIELD
} // SHIELD

impl EventEnd { // SHIELD
    pub(super) fn of(state: &Arc<ActorRuntimeState>, instance: &Arc<Instance>) -> Self { // SHIELD
        Self {
            state: Arc::downgrade(state), // SHIELD
            instance: Arc::downgrade(instance), // SHIELD
            loaded: Weak::new(), // SHIELD
        } // SHIELD
    } // SHIELD

    pub(super) fn of_loaded_code(state: &Arc<ActorRuntimeState>, context: &IoContext) -> Self { // SHIELD
        Self {
            state: Arc::downgrade(state), // SHIELD
            instance: Weak::new(), // SHIELD
            loaded: Arc::downgrade(&context.allowance), // SHIELD
        } // SHIELD
    } // SHIELD

    pub(super) fn stop_soon(&self) { // SHIELD
        let Some(state) = self.state.upgrade() else { // SHIELD
            return; // SHIELD
        }; // SHIELD
        if self.loaded.strong_count() > 0 { // SHIELD
            let action = Action::EndTurns(self.loaded.clone(), Cut::Stop(STOPPING.into())); // SHIELD
            schedule(&state, Weak::new(), stop_grace(), action); // SHIELD
            return; // SHIELD
        } // SHIELD
        let Some(instance) = self.instance.upgrade() else { // SHIELD
            return; // SHIELD
        }; // SHIELD
        instance.told_to_stop(); // SHIELD
        if instance.cut().is_some() { // SHIELD
            return; // SHIELD
        } // SHIELD
        let alarm_time = lock(&instance.alarm_time).upgrade(); // SHIELD
        if let Some(alarm_time) = alarm_time.filter(|alarm_time| { // SHIELD
            alarm_time.armed.load(Ordering::Acquire) && alarm_time.passed() // SHIELD
        }) { // SHIELD
            return alarm_time.fire_now(); // SHIELD
        } // SHIELD
        schedule( // SHIELD
            &state, // SHIELD
            Arc::downgrade(&instance), // SHIELD
            stop_grace(), // SHIELD
            Action::End(Cut::Stop(STOPPING.into())), // SHIELD
        ); // SHIELD
    } // SHIELD

    pub(super) fn end_refused(&self) { // SHIELD
        let (Some(state), Some(instance)) = (self.state.upgrade(), self.instance.upgrade()) else { // SHIELD
            return; // SHIELD
        }; // SHIELD
        if !RuntimeClass::of(&instance.scope).is_some_and(RuntimeClass::is_shared) { // SHIELD
            end_from_outside(&state, &instance, Cut::Stop(STOPPING.into())); // SHIELD
        } // SHIELD
    } // SHIELD
} // SHIELD

fn report_not_ended(state: &ActorRuntimeState, instance: &Arc<Instance>, since_ms: f64) { // SHIELD
    if instance.ended() { // SHIELD
        return; // SHIELD
    } // SHIELD
    let waiting = contexts_of(state, instance).len(); // SHIELD
    if waiting == 0 { // SHIELD
        return; // SHIELD
    } // SHIELD
    let holds = lock(&state.turns.running).as_ref().map(|running| { // SHIELD
        running // SHIELD
            .instance // SHIELD
            .as_ref() // SHIELD
            .map_or_else(|| "a Worker's request".to_string(), |it| it.scope.clone()) // SHIELD
    }); // SHIELD
    let holds = holds.unwrap_or_else(|| "no turn".to_string()); // SHIELD
    let cause = instance // SHIELD
        .cut() // SHIELD
        .map(|cut| cut.message(Some(&instance.scope))) // SHIELD
        .unwrap_or_default();
    let seconds = (stopwatch_ms() - since_ms) / 1000.0; // SHIELD
    tracing::warn!(
        event = "cut_not_ended", // SHIELD
        cell = %instance.scope, // SHIELD
        cause, // SHIELD
        turn = holds, // SHIELD
        seconds, // SHIELD
        waiting, // SHIELD
        "an object that was ended still waits for its isolate" // SHIELD
    ); // SHIELD
    tracing::info!(target: "cotrace::js", ev = "js.cut_not_ended", cell = %instance.scope, cause, turn = holds, seconds, waiting); // SHIELD
} // SHIELD

pub(super) fn cut_instance(state: &ActorRuntimeState, instance: &Arc<Instance>, cut: &Cut) { // SHIELD
    instance.mark(state, cut.clone()); // SHIELD
    wake_events(state, instance); // SHIELD
} // SHIELD

pub(super) fn end_released(state: &ActorRuntimeState, instance: &Arc<Instance>, cut: &Cut) { // SHIELD
    instance.told_to_stop(); // SHIELD
    cut_instance(state, instance, cut); // SHIELD
} // SHIELD

pub(super) fn refusal( // SHIELD
    state: &ActorRuntimeState, // SHIELD
    instance: impl FnOnce() -> Option<Arc<Instance>>, // SHIELD
) -> Option<&'static str> {
    let turn_is_cut = state.turns.cut.load(Ordering::Relaxed); // SHIELD
    if !turn_is_cut && state.turns.closed.load(Ordering::SeqCst) == 0 { // SHIELD
        return None; // SHIELD
    } // SHIELD
    let instance = instance()?; // SHIELD
    if instance.cut().is_some() || (turn_is_cut && runs(state, &instance)) { // SHIELD
        return Some(super::ENDED_INSTANCE_BLOCK); // SHIELD
    } // SHIELD
    let refused = { // SHIELD
        let mut last = lock(&state.turns.last); // SHIELD
        let last = last.as_mut().filter(|last| last.ends(&instance))?; // SHIELD
        let refused = last.refused.entry(instance.id).or_default(); // SHIELD
        *refused += 1; // SHIELD
        *refused // SHIELD
    }; // SHIELD
    if refused > MOST_REFUSED { // SHIELD
        if let Some(running) = lock(&state.turns.running).as_mut().filter(|running| running.cut.is_none()) { // SHIELD
            fire(state, running, Cut::Stop(STOPPING.into())); // SHIELD
        } // SHIELD
    } // SHIELD
    Some(STOPPING) // SHIELD
} // SHIELD

impl Last { // SHIELD
    fn ends(&self, instance: &Arc<Instance>) -> bool { // SHIELD
        let of_the_event = self.event.as_ref().and_then(|event| event.instance.as_ref()); // SHIELD
        of_the_event.is_some_and(|ending| Arc::ptr_eq(ending, instance)) // SHIELD
            || instance.is_stopping() // SHIELD
            || is_named_to_stop(&instance.scope) // SHIELD
            || crate::storage::place_of(&instance.scope).is_some_and(|it| is_named_to_stop(&it.root_scope)) // SHIELD
    } // SHIELD
} // SHIELD

pub(super) fn is_ending(state: &ActorRuntimeState, context: &Arc<IoContext>) -> bool { // SHIELD
    lock(&state.turns.last).as_ref().is_some_and(|last| match &context.instance { // SHIELD
        Some(instance) => last.ends(instance), // SHIELD
        None => last.event.as_ref().is_some_and(|event| Arc::ptr_eq(event, context)), // SHIELD
    }) // SHIELD
} // SHIELD

pub(super) fn refuses_timer(state: &ActorRuntimeState, context: impl FnOnce() -> Arc<IoContext>) -> bool { // SHIELD
    if state.turns.closed.load(Ordering::SeqCst) == 0 || !is_ending(state, &context()) { // SHIELD
        return false;
    }
    let timers = lock(&state.turns.last).as_mut().map_or(0, |last| { // SHIELD
        last.timers += 1; // SHIELD
        last.timers // SHIELD
    }); // SHIELD
    timers <= super::LAST_ROUNDS // SHIELD
} // SHIELD

pub(super) fn tells_again(state: &ActorRuntimeState, request: Option<u64>) -> bool { // SHIELD
    let mut told = lock(&state.turns.told); // SHIELD
    let times = told.entry(request.unwrap_or_default()).or_default(); // SHIELD
    *times += 1; // SHIELD
    *times <= 1000 // SHIELD
} // SHIELD

fn wake_events(state: &ActorRuntimeState, instance: &Arc<Instance>) { // SHIELD
    for context in contexts_of(state, instance) { // SHIELD
        context.handed_wake.notify_one(); // SHIELD
    } // SHIELD
} // SHIELD

fn contexts_of(state: &ActorRuntimeState, instance: &Arc<Instance>) -> Vec<Arc<IoContext>> { // SHIELD
    let all: Vec<_> = lock(&state.io_contexts) // SHIELD
        .values() // SHIELD
        .filter_map(Weak::upgrade) // SHIELD
        .collect(); // SHIELD
    let of = |context: &Arc<IoContext>| { // SHIELD
        let own = context.instance.as_ref(); // SHIELD
        own.is_some_and(|own| Arc::ptr_eq(own, instance)) // SHIELD
    }; // SHIELD
    all.into_iter().filter(of).collect() // SHIELD
}

#[cfg(unix)]
fn clock_nanos(clock: libc::clockid_t) -> Option<u64> {
    let mut time = std::mem::MaybeUninit::<libc::timespec>::uninit();
    if unsafe { libc::clock_gettime(clock, time.as_mut_ptr()) } != 0 {
        return None;
    }
    let time = unsafe { time.assume_init() };
    let seconds = u64::try_from(time.tv_sec).ok()?;
    let nanos = u64::try_from(time.tv_nsec).ok()?;
    seconds.checked_mul(1_000_000_000)?.checked_add(nanos)
}

pub(crate) fn platform_thread_cpu_nanos() -> Option<u64> { // SHIELD
    #[cfg(unix)]
    return clock_nanos(libc::CLOCK_THREAD_CPUTIME_ID); // SHIELD
    #[cfg(not(unix))]
    None
}

#[cfg(target_os = "linux")]
#[derive(Clone, Copy)]
struct TargetThreadCpuClock(libc::clockid_t);

#[cfg(target_os = "linux")]
impl TargetThreadCpuClock {
    fn current() -> Option<Self> {
        unsafe extern "C" {
            fn pthread_getcpuclockid(
                thread: libc::pthread_t,
                clock_id: *mut libc::clockid_t,
            ) -> libc::c_int;
        }
        let mut clock_id = std::mem::MaybeUninit::<libc::clockid_t>::uninit();
        if unsafe { pthread_getcpuclockid(libc::pthread_self(), clock_id.as_mut_ptr()) } != 0 {
            return None;
        }
        Some(Self(unsafe { clock_id.assume_init() }))
    }

    fn nanos(self) -> Option<u64> {
        clock_nanos(self.0)
    }
}

#[cfg(target_os = "macos")]
#[derive(Clone, Copy)]
struct TargetThreadCpuClock(libc::mach_port_t);

#[cfg(target_os = "macos")]
impl TargetThreadCpuClock {
    fn current() -> Option<Self> {
        Some(Self(unsafe {
            libc::pthread_mach_thread_np(libc::pthread_self())
        }))
    }

    fn nanos(self) -> Option<u64> {
        let mut info = std::mem::MaybeUninit::<libc::thread_basic_info>::uninit();
        let mut count = libc::THREAD_BASIC_INFO_COUNT;
        let status = unsafe {
            libc::thread_info(
                self.0,
                u32::try_from(libc::THREAD_BASIC_INFO).expect("thread info flavor is positive"),
                info.as_mut_ptr().cast::<libc::integer_t>(),
                &mut count,
            )
        };
        if status != libc::KERN_SUCCESS {
            return None;
        }
        let info = unsafe { info.assume_init() };
        let user_seconds = u64::try_from(info.user_time.seconds).ok()?;
        let user_micros = u64::try_from(info.user_time.microseconds).ok()?;
        let system_seconds = u64::try_from(info.system_time.seconds).ok()?;
        let system_micros = u64::try_from(info.system_time.microseconds).ok()?;
        user_seconds
            .checked_add(system_seconds)?
            .checked_mul(1_000_000_000)?
            .checked_add(user_micros.checked_add(system_micros)?.checked_mul(1_000)?)
    }
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
#[derive(Clone, Copy)]
struct TargetThreadCpuClock;

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
impl TargetThreadCpuClock {
    fn current() -> Option<Self> {
        None
    }

    fn nanos(self) -> Option<u64> {
        None
    }
}

const AGAIN: Duration = Duration::from_millis(10); // SHIELD

struct Watcher { // SHIELD
    started: Instant,
    isolates: Mutex<Vec<Weak<ActorRuntimeState>>>, // SHIELD
    deadlines: Mutex<HashMap<u64, Arc<Deadline>>>, // SHIELD
    next: AtomicU64, // SHIELD
    asleep: Mutex<()>, // SHIELD
    bell: Condvar, // SHIELD
} // SHIELD

impl Watcher { // SHIELD
    fn get() -> &'static Watcher { // SHIELD
        static WATCHER: OnceLock<Watcher> = OnceLock::new(); // SHIELD
        static THREAD: std::sync::Once = std::sync::Once::new(); // SHIELD
        let watcher = WATCHER.get_or_init(|| Watcher { // SHIELD
            started: Instant::now(),
            isolates: Mutex::default(), // SHIELD
            deadlines: Mutex::default(), // SHIELD
            next: AtomicU64::new(u64::MAX), // SHIELD
            asleep: Mutex::default(), // SHIELD
            bell: Condvar::new(), // SHIELD
        }); // SHIELD
        THREAD.call_once(|| { // SHIELD
            std::thread::Builder::new()
                .name("cellobjects-turn-watch".to_string()) // SHIELD
                .spawn(|| watcher.run()) // SHIELD
                .expect("spawn the thread that watches turns"); // SHIELD
        }); // SHIELD
        watcher // SHIELD
    } // SHIELD

    fn look_by(&self, at: Instant) { // SHIELD
        let at = at.saturating_duration_since(self.started).as_nanos() as u64; // SHIELD
        if at < self.next.load(Ordering::SeqCst) && at < self.next.fetch_min(at, Ordering::SeqCst) { // SHIELD
            let _asleep = lock(&self.asleep); // SHIELD
            self.bell.notify_one(); // SHIELD
        } // SHIELD
    } // SHIELD

    fn run(&self) -> ! { // SHIELD
        loop { // SHIELD
            let mut asleep = lock(&self.asleep); // SHIELD
            loop { // SHIELD
                let next = self.next.load(Ordering::SeqCst); // SHIELD
                let now = self.started.elapsed().as_nanos() as u64; // SHIELD
                if next <= now { // SHIELD
                    break; // SHIELD
                } // SHIELD
                asleep = match next { // SHIELD
                    u64::MAX => self.bell.wait(asleep), // SHIELD
                    next => self // SHIELD
                        .bell // SHIELD
                        .wait_timeout(asleep, Duration::from_nanos(next - now)) // SHIELD
                        .map(|(asleep, _)| asleep) // SHIELD
                        .map_err(|poison| std::sync::PoisonError::new(poison.into_inner().0)), // SHIELD
                } // SHIELD
                .unwrap_or_else(std::sync::PoisonError::into_inner); // SHIELD
            } // SHIELD
            drop(asleep); // SHIELD
            self.next.store(u64::MAX, Ordering::SeqCst); // SHIELD
            let mut isolates = std::mem::take(&mut *lock(&self.isolates)); // SHIELD
            isolates.retain(|isolate| { // SHIELD
                let Some(state) = isolate.upgrade() else { // SHIELD
                    return false;
                };
                if let Some(again) = look(&state) { // SHIELD
                    self.look_by(Instant::now() + again); // SHIELD
                } // SHIELD
                true // SHIELD
            }); // SHIELD
            lock(&self.isolates).append(&mut isolates); // SHIELD
            self.look_at_deadlines(); // SHIELD
        } // SHIELD
    } // SHIELD

    fn look_at_deadlines(&self) { // SHIELD
        let now = stopwatch_ms(); // SHIELD
        let mut due = Vec::new();
        let mut next: Option<f64> = None; // SHIELD
        lock(&self.deadlines).retain(|_, deadline| { // SHIELD
            if !deadline.armed.load(Ordering::Acquire) { // SHIELD
                return false;
            }
            if deadline.at_ms <= now { // SHIELD
                due.push(deadline.clone()); // SHIELD
                return false;
            }
            next = Some(next.map_or(deadline.at_ms, |next| next.min(deadline.at_ms))); // SHIELD
            true // SHIELD
        }); // SHIELD
        for deadline in due { // SHIELD
            deadline.fire_now(); // SHIELD
        } // SHIELD
        if let Some(next) = next {
            let left = Duration::from_secs_f64(((next - now) / 1000.0).max(0.001)); // SHIELD
            self.look_by(Instant::now() + left.min(LOOK_AT_LEAST)); // SHIELD
        } // SHIELD
    } // SHIELD
} // SHIELD

fn look(state: &ActorRuntimeState) -> Option<Duration> { // SHIELD
    let mut slot = lock(&state.turns.running); // SHIELD
    let running = slot.as_mut()?; // SHIELD
    if let Some(cut) = running.cut.clone() { // SHIELD
        let went_on = running.went_on(); // SHIELD
        if went_on >= may_go_on() { // SHIELD
            end_engine(state, Some(running), Bound::Time(went_on)); // SHIELD
        } // SHIELD
        fire(state, running, cut); // SHIELD
        return Some(AGAIN); // SHIELD
    } // SHIELD
    let left = running.left?.saturating_sub(running.since_counted()); // SHIELD
    if !left.is_zero() { // SHIELD
        return Some(left.max(Duration::from_millis(1))); // SHIELD
    } // SHIELD
    let cut = Cut::Limit(running.allowance.limit_ms?); // SHIELD
    fire(state, running, cut); // SHIELD
    Some(AGAIN) // SHIELD
} // SHIELD

pub(super) fn register(state: &Arc<ActorRuntimeState>, isolate: v8::IsolateHandle) { // SHIELD
    let _ = state.turns.isolate.set(isolate); // SHIELD
    lock(&Watcher::get().isolates).push(Arc::downgrade(state)); // SHIELD
} // SHIELD
