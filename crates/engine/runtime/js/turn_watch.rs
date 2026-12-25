// Lines that end in "SHIELD" are new or changed by Reactive Technologies LLC,
// Copyright 2026. What is new in them is under the PolyForm Shield License 1.0.0
// only: see LICENSE at the top of the repository. The other lines stay under the
// licenses that NOTICE and THIRD-PARTY-NOTICES.txt name.

use super::ActorRuntimeState; // SHIELD
use super::AlarmClaim; // SHIELD
use super::ExecutionTermination; // SHIELD
use super::IoContext; // SHIELD
use std::cell::Cell; // SHIELD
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
    Stop(Arc<str>), // SHIELD
    AlarmTime, // SHIELD
    Reset { // SHIELD
        reason: Arc<str>, // SHIELD
        mark: Arc<str>, // SHIELD
        own: bool, // SHIELD
    }, // SHIELD
} // SHIELD

impl Cut { // SHIELD
    pub(super) fn error(&self, cell: Option<&str>) -> anyhow::Error { // SHIELD
        match self { // SHIELD
            Cut::Limit(_) => { // SHIELD
                anyhow::Error::new(crate::engine_api::CpuLimitExceeded(self.message(cell))) // SHIELD
            } // SHIELD
            Cut::Stop(reason) => anyhow::anyhow!("{RESET_MARK}{reason}"), // SHIELD
            Cut::AlarmTime => anyhow::anyhow!("{RESET_MARK}{ALARM_TIME}"), // SHIELD
            Cut::Reset { reason, mark, .. } => anyhow::anyhow!("{mark}{reason}"), // SHIELD
        } // SHIELD
    } // SHIELD

    pub(super) fn counts(&self, scope: &str) -> bool { // SHIELD
        match self { // SHIELD
            Cut::Limit(_) | Cut::AlarmTime | Cut::Reset { own: true, .. } => { // SHIELD
                !super::runtime_supplies(scope) // SHIELD
            } // SHIELD
            Cut::Stop(_) | Cut::Reset { own: false, .. } => false, // SHIELD
        } // SHIELD
    } // SHIELD

    pub(super) fn message(&self, cell: Option<&str>) -> String { // SHIELD
        let class = cell.and_then(crate::reserved::reserved_class_of); // SHIELD
        match self { // SHIELD
            Cut::Limit(_) if class == Some(crate::reserved::D1_CLASS) => { // SHIELD
                "D1 DB exceeded its CPU time limit and was reset.".to_string() // SHIELD
            } // SHIELD
            Cut::Limit(limit_ms) => format!("Worker exceeded CPU limit of {limit_ms} ms"), // SHIELD
            Cut::AlarmTime => ALARM_TIME.to_string(), // SHIELD
            Cut::Stop(reason) | Cut::Reset { reason, .. } => reason.to_string(), // SHIELD
        } // SHIELD
    } // SHIELD
} // SHIELD

pub struct Instance { // SHIELD
    pub(super) scope: String, // SHIELD
    pub(super) id: u64, // SHIELD
    pub(super) allowance: Arc<Allowance>, // SHIELD
    cut: OnceLock<Cut>, // SHIELD
    ended: AtomicBool, // SHIELD
    unended: AtomicBool, // SHIELD
    pub(super) alarm: Mutex<Option<Arc<AlarmClaim>>>, // SHIELD
    stopping: AtomicBool, // SHIELD
    alarm_time: Mutex<Weak<Deadline>>, // SHIELD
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
            state.turns.unended.fetch_add(1, Ordering::SeqCst); // SHIELD
            if self.ended.load(Ordering::SeqCst) { // SHIELD
                self.count_out(state); // SHIELD
            } // SHIELD
        } // SHIELD
        true // SHIELD
    } // SHIELD

    fn count_out(&self, state: &ActorRuntimeState) { // SHIELD
        if self.unended.swap(false, Ordering::SeqCst) { // SHIELD
            state.turns.unended.fetch_sub(1, Ordering::SeqCst); // SHIELD
        }
    }

    pub(super) fn ended(&self) -> bool { // SHIELD
        self.ended.load(Ordering::SeqCst) // SHIELD
    } // SHIELD

    pub(super) fn is_stopping(&self) -> bool { // SHIELD
        self.stopping.load(Ordering::Acquire) // SHIELD
    } // SHIELD

    pub(super) fn told_to_stop(&self) { // SHIELD
        self.stopping.store(true, Ordering::Release); // SHIELD
    }
}

struct Running { // SHIELD
    clock: Option<TargetThreadCpuClock>, // SHIELD
    allowance: Arc<Allowance>, // SHIELD
    instance: Option<Arc<Instance>>, // SHIELD
    left: Option<Duration>, // SHIELD
    counted_cpu: Option<u64>, // SHIELD
    counted_at: Instant, // SHIELD
    cut: Option<Cut>, // SHIELD
} // SHIELD

impl Running { // SHIELD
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
    unended: AtomicUsize, // SHIELD
    instances: Mutex<HashMap<String, Arc<Instance>>>, // SHIELD
} // SHIELD

thread_local! {
    static CUT: Cell<*const AtomicBool> = const { Cell::new(std::ptr::null()) }; // SHIELD
} // SHIELD

pub(super) struct Turn<'a> { // SHIELD
    state: &'a Arc<ActorRuntimeState>, // SHIELD
    outer: *const AtomicBool, // SHIELD
} // SHIELD

impl Drop for Turn<'_> { // SHIELD
    fn drop(&mut self) {
        if leave(self.state) { // SHIELD
            *lock(&self.state.termination) = None; // SHIELD
            if let Some(isolate) = self.state.turns.isolate.get() { // SHIELD
                isolate.cancel_terminate_execution(); // SHIELD
            } // SHIELD
        } // SHIELD
        CUT.set(self.outer); // SHIELD
    } // SHIELD
} // SHIELD

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> { // SHIELD
    mutex // SHIELD
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

pub(super) fn enter(state: &Arc<ActorRuntimeState>) -> Turn<'_> { // SHIELD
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

pub(super) fn charge_last(state: &Arc<ActorRuntimeState>) { // SHIELD
    charge_to(state, Allowance::new(Some(LAST_TURN_MS), false), None); // SHIELD
} // SHIELD

fn charge_to( // SHIELD
    state: &Arc<ActorRuntimeState>, // SHIELD
    allowance: Arc<Allowance>, // SHIELD
    instance: Option<Arc<Instance>>, // SHIELD
) { // SHIELD
    let now = Instant::now();
    let left = allowance.begin(now); // SHIELD
    let clock = left.and_then(|_| TargetThreadCpuClock::current()); // SHIELD
    let mut running = Running { // SHIELD
        clock, // SHIELD
        allowance, // SHIELD
        instance, // SHIELD
        left, // SHIELD
        counted_cpu: clock.and_then(TargetThreadCpuClock::nanos), // SHIELD
        counted_at: now, // SHIELD
        cut: None, // SHIELD
    }; // SHIELD
    let mut until = left.map(|left| now + left); // SHIELD
    { // SHIELD
        let mut slot = lock(&state.turns.running); // SHIELD
        if let Some(cut) = running // SHIELD
            .instance // SHIELD
            .as_ref() // SHIELD
            .and_then(|instance| instance.cut()) // SHIELD
        { // SHIELD
            let cut = cut.clone(); // SHIELD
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
    state.turns.cut.store(true, Ordering::Relaxed); // SHIELD
    if let Some(isolate) = state.turns.isolate.get() { // SHIELD
        isolate.terminate_execution(); // SHIELD
    } // SHIELD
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
    let instance = Arc::new(Instance { // SHIELD
        scope: scope.to_string(),
        id: NEXT_ID.fetch_add(1, Ordering::Relaxed), // SHIELD
        allowance: Allowance::new(limit_ms(), true), // SHIELD
        cut: OnceLock::new(), // SHIELD
        ended: AtomicBool::new(false), // SHIELD
        unended: AtomicBool::new(false), // SHIELD
        alarm: Mutex::new(None), // SHIELD
        stopping: AtomicBool::new(false), // SHIELD
        alarm_time: Mutex::new(Weak::new()), // SHIELD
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
        let Some(state) = self.0.upgrade() else { // SHIELD
            return;
        };
        if let Some(instance) = open_instance(&state, scope) { // SHIELD
            let (reason, mark) = (reason.into(), RESET_MARK.into()); // SHIELD
            end_from_outside(&state, &instance, Cut::Reset { reason, mark, own: false }); // SHIELD
        } // SHIELD
    } // SHIELD

} // SHIELD

fn end_from_outside(state: &Arc<ActorRuntimeState>, instance: &Arc<Instance>, cut: Cut) { // SHIELD
    { // SHIELD
        let mut running = lock(&state.turns.running); // SHIELD
        if instance.mark(state, cut) { // SHIELD
            schedule( // SHIELD
                state, // SHIELD
                instance, // SHIELD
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
    } // SHIELD
    wake_events(state, instance); // SHIELD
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
        let (Some(state), Some(instance)) = (self.state.upgrade(), self.instance.upgrade()) else { // SHIELD
            return; // SHIELD
        }; // SHIELD
        match &self.action { // SHIELD
            Action::End(cut) => end_from_outside(&state, &instance, cut.clone()), // SHIELD
            Action::Report { since_ms } => report_not_ended(&state, &instance, *since_ms), // SHIELD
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
    let deadline = schedule(state, instance, time, Action::End(Cut::AlarmTime)); // SHIELD
    *lock(&instance.alarm_time) = Arc::downgrade(&deadline); // SHIELD
    Armed(deadline) // SHIELD
} // SHIELD

fn schedule( // SHIELD
    state: &Arc<ActorRuntimeState>, // SHIELD
    instance: &Arc<Instance>, // SHIELD
    after: Duration, // SHIELD
    action: Action,
) -> Arc<Deadline> { // SHIELD
    static NEXT_ID: AtomicU64 = AtomicU64::new(1);
    let id = NEXT_ID.fetch_add(1, Ordering::Relaxed); // SHIELD
    let deadline = Arc::new(Deadline { // SHIELD
        id, // SHIELD
        at_ms: stopwatch_ms() + after.as_secs_f64() * 1000.0, // SHIELD
        state: Arc::downgrade(state), // SHIELD
        instance: Arc::downgrade(instance), // SHIELD
        action, // SHIELD
        armed: AtomicBool::new(true), // SHIELD
    }); // SHIELD
    let watcher = Watcher::get(); // SHIELD
    lock(&watcher.deadlines).insert(id, deadline.clone()); // SHIELD
    watcher.look_by(Instant::now() + after.min(LOOK_AT_LEAST)); // SHIELD
    deadline // SHIELD
} // SHIELD

#[derive(Clone)]
pub(super) struct EventEnd { // SHIELD
    state: Weak<ActorRuntimeState>, // SHIELD
    instance: Weak<Instance>, // SHIELD
} // SHIELD

impl EventEnd { // SHIELD
    pub(super) fn of(state: &Arc<ActorRuntimeState>, instance: &Arc<Instance>) -> Self { // SHIELD
        Self {
            state: Arc::downgrade(state), // SHIELD
            instance: Arc::downgrade(instance), // SHIELD
        } // SHIELD
    } // SHIELD

    pub(super) fn stop_soon(&self) { // SHIELD
        let (Some(state), Some(instance)) = (self.state.upgrade(), self.instance.upgrade()) else { // SHIELD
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
            &instance, // SHIELD
            stop_grace(), // SHIELD
            Action::End(Cut::Stop(STOPPING.into())), // SHIELD
        ); // SHIELD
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

pub(super) fn storage_closed(state: &ActorRuntimeState, context: impl FnOnce() -> Option<Arc<IoContext>>) -> bool { // SHIELD
    if state.turns.unended.load(Ordering::SeqCst) == 0 { // SHIELD
        return false;
    }
    context()
        .and_then(|context| context.instance.clone()) // SHIELD
        .is_some_and(|instance| instance.cut().is_some()) // SHIELD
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
