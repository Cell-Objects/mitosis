// Lines that end in "SHIELD" are new or changed by Reactive Technologies LLC,
// Copyright 2026. What is new in them is under the PolyForm Shield License 1.0.0
// only: see LICENSE at the top of the repository. The other lines stay under the
// licenses that NOTICE and THIRD-PARTY-NOTICES.txt name.

#![allow(clippy::disallowed_methods, clippy::disallowed_types)]

use crate::holder::Handle; // SHIELD
use crate::host_services::HostServices;
use rand::RngCore;
use std::cell::RefCell;
use std::collections::HashMap;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::task::{Context, Poll};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::time::Instant; // SHIELD

static PROCESS_DOMAIN: OnceLock<ProductionDomain> = OnceLock::new();
static FALLBACK_SERVICES: OnceLock<Arc<HostServices>> = OnceLock::new();
static RUNTIME_SERVICES: OnceLock<Mutex<HashMap<tokio::runtime::Id, Weak<HostServices>>>> =
    OnceLock::new();
static SELECT_STATE: OnceLock<AtomicU64> = OnceLock::new();

thread_local! {
    static SPAWNS: RefCell<Vec<Spawn>> = const { RefCell::new(Vec::new()) };
}

struct ProductionDomain {
    owner: Arc<ProductionDomainOwner>,
    services: Arc<HostServices>,
    filesystem: Arc<dyn cellobjects_ltx::FileSystem>,
    next_async_op: AtomicU64,
}

impl ProductionDomain {
    fn new(handle: tokio::runtime::Handle) -> Self {
        let owner = Arc::new(ProductionDomainOwner::new(handle));
        let token = DomainToken::new(&owner);
        let services = Arc::new(HostServices::production());
        services.bind_domain(token.clone());
        Self {
            owner,
            services,
            filesystem: Arc::new(cellobjects_ltx::DirectFileSystem),
            next_async_op: AtomicU64::new(1),
        }
    }
}

fn current_domain() -> &'static ProductionDomain {
    PROCESS_DOMAIN
        .get()
        .expect("asyncrt::set_host_handle must run before the first spawn or domain access")
}

struct ProductionDomainOwner {
    handle: tokio::runtime::Handle,
    started_at: Instant,
}

impl ProductionDomainOwner {
    fn new(handle: tokio::runtime::Handle) -> Self {
        Self {
            handle,
            started_at: Instant::now(),
        }
    }
}

#[derive(Clone)]
pub(crate) struct DomainToken {
    inner: Weak<ProductionDomainOwner>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct DomainClosed;

impl fmt::Display for DomainClosed {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("execution domain is closed")
    }
}

impl std::error::Error for DomainClosed {}

impl DomainToken {
    fn new(owner: &Arc<ProductionDomainOwner>) -> Self {
        Self {
            inner: Arc::downgrade(owner),
        }
    }

    fn owner(&self) -> Result<Arc<ProductionDomainOwner>, DomainClosed> {
        self.inner.upgrade().ok_or(DomainClosed)
    }

    pub(crate) fn same_owner(&self, other: &Self) -> bool {
        Weak::ptr_eq(&self.inner, &other.inner)
    }

    pub(crate) fn mono_ms(&self) -> Result<u64, DomainClosed> {
        Ok(self.owner()?.started_at.elapsed().as_millis() as u64)
    }

    pub(crate) fn sleep_until(&self, deadline_ms: u64) -> Result<Sleep, DomainClosed> {
        let owner = self.owner()?;
        let now_ms = owner.started_at.elapsed().as_millis() as u64;
        let wait = Duration::from_millis(deadline_ms.saturating_sub(now_ms));
        let _entered = owner.handle.enter();
        Ok(Box::pin(tokio::time::sleep(wait)))
    }

    #[track_caller]
    pub(crate) fn spawn_detached<T, F>(
        &self,
        _root: impl Into<String>,
        future: F,
    ) -> Result<TaskHandle<T>, DomainClosed>
    where
        T: Send + 'static,
        F: Future<Output = T> + Send + 'static,
    {
        let owner = self.owner()?;
        Ok(TaskHandle {
            inner: owner.handle.spawn(future),
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TaskPanic {
    pub message: String,
}

impl fmt::Display for TaskPanic {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.message)
    }
}

impl std::error::Error for TaskPanic {}

pub struct TaskHandle<T> {
    inner: tokio::task::JoinHandle<T>,
}

impl<T> Unpin for TaskHandle<T> {}

impl<T> TaskHandle<T> {}

impl<T> Future for TaskHandle<T> {
    type Output = Result<T, TaskPanic>;

    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        Pin::new(&mut self.get_mut().inner)
            .poll(context)
            .map(|result| {
                result.map_err(|error| TaskPanic {
                    message: error.to_string(),
                })
            })
    }
}

pub fn set_host_handle(handle: tokio::runtime::Handle) {
    assert!(
        PROCESS_DOMAIN.set(ProductionDomain::new(handle)).is_ok(),
        "asyncrt::set_host_handle must run exactly once"
    );
}

pub fn op_handle() -> tokio::runtime::Handle {
    current_domain().owner.handle.clone()
}

pub fn spawn<T, F>(future: F) -> TaskHandle<T>
where
    T: Send + 'static,
    F: Future<Output = T> + Send + 'static,
{
    TaskHandle {
        inner: current_domain().owner.handle.spawn(future),
    }
}

pub fn fs() -> Arc<dyn cellobjects_ltx::FileSystem> {
    current_domain().filesystem.clone()
}

pub fn filesystem_name_max(path: &std::path::Path) -> std::io::Result<Option<i64>> {
    let directory = std::fs::File::open(path)?;
    nix::unistd::fpathconf(&directory, nix::unistd::PathconfVar::NAME_MAX).map_err(Into::into)
}

pub fn wall_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

pub fn mono_ms() -> u64 {
    current_domain().owner.started_at.elapsed().as_millis() as u64
}

pub fn mono_us() -> u64 {
    current_domain().owner.started_at.elapsed().as_micros() as u64
}

fn mix_select(mut value: u64) -> u64 {
    value = (value ^ (value >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    value = (value ^ (value >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    value ^ (value >> 31)
}

pub fn select_start(branches: u32) -> u32 {
    debug_assert!(branches > 0);
    let state = SELECT_STATE
        .get_or_init(|| AtomicU64::new(rand::rngs::OsRng.next_u64()))
        .fetch_add(0x9e37_79b9_7f4a_7c15, Ordering::Relaxed)
        .wrapping_add(0x9e37_79b9_7f4a_7c15);
    (mix_select(state) % u64::from(branches)) as u32
}

pub fn services() -> Arc<HostServices> {
    PROCESS_DOMAIN
        .get()
        .map(|domain| domain.services.clone())
        .unwrap_or_else(|| {
            FALLBACK_SERVICES
                .get_or_init(|| Arc::new(HostServices::production()))
                .clone()
        })
}

pub(crate) fn runtime_services() -> Arc<HostServices> {
    if let Some(domain) = PROCESS_DOMAIN.get() {
        return domain.services.clone();
    }
    match tokio::runtime::Handle::try_current() {
        Ok(handle) => services_of(handle), // SHIELD
        Err(_) => services(), // SHIELD
    } // SHIELD
} // SHIELD


pub(crate) fn services_of(handle: tokio::runtime::Handle) -> Arc<HostServices> { // SHIELD
    let mut runtimes = RUNTIME_SERVICES
        .get_or_init(|| Mutex::new(HashMap::new()))
        .lock()
        .unwrap();
    runtimes.retain(|_, services| {
        services.upgrade().is_some_and(|services| {
            services
                .domain_token()
                .is_some_and(|domain| domain.mono_ms().is_ok())
        })
    });
    if let Some(services) = runtimes.get(&handle.id()).and_then(Weak::upgrade) {
        return services;
    }
    let owner = Arc::new(ProductionDomainOwner::new(handle.clone()));
    let token = DomainToken::new(&owner);
    let services = Arc::new(HostServices::production());
    services.bind_domain(token);
    let anchor_services = services.clone();
    let anchor_owner = owner;
    handle.spawn(async move {
        std::future::pending::<()>().await;
        drop((anchor_services, anchor_owner));
    });
    runtimes.insert(handle.id(), Arc::downgrade(&services));
    services
}

pub type Sleep = Pin<Box<dyn Future<Output = ()> + Send>>;

pub fn sleep_until(deadline_ms: u64) -> Sleep {
    let wait = Duration::from_millis(deadline_ms.saturating_sub(mono_ms()));
    Box::pin(tokio::time::sleep(wait))
}

pub fn sleep(duration: Duration) -> Sleep {
    sleep_until(mono_ms().saturating_add(duration.as_millis() as u64))
}

pub enum OpOut {
    Str(String),
    Bytes(Vec<u8>),
    Heard(tokio::sync::oneshot::Sender<()>), // SHIELD
}

impl From<String> for OpOut {
    fn from(value: String) -> Self {
        Self::Str(value)
    }
}

impl From<Vec<u8>> for OpOut {
    fn from(value: Vec<u8>) -> Self {
        Self::Bytes(value)
    }
}

pub type OpFuture = Pin<Box<dyn Future<Output = Result<OpOut, String>> + Send>>;

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum OpLifetime {
    Handler,
    IoContext,
    Invocation,
    Unrefed,
    FacetEvent,
}

struct Spawn {
    binding_traced: bool, // SHIELD
    id: u64,
    future: OpFuture,
    lifetime: OpLifetime,
    owner: Option<u64>,
    timer: Option<Handle>, // SHIELD
}

fn enqueue_with_lifetime<T: Into<OpOut>>(
    future: impl Future<Output = Result<T, String>> + Send + 'static,
    lifetime: OpLifetime,
) -> u64 {
    let (id, future) = operation(future); // SHIELD
    SPAWNS.with(|spawns| {
        spawns.borrow_mut().push(Spawn {
            binding_traced: false, // SHIELD
            id, // SHIELD
            future, // SHIELD
            lifetime, // SHIELD
            owner: None, // SHIELD
            timer: None, // SHIELD
        }) // SHIELD
    }); // SHIELD
    id // SHIELD
} // SHIELD

pub(crate) fn operation<T: Into<OpOut>>( // SHIELD
    future: impl Future<Output = Result<T, String>> + Send + 'static,
) -> (u64, OpFuture) { // SHIELD
    let id = current_domain()
        .next_async_op
        .fetch_add(1, Ordering::Relaxed);
    (id, Box::pin(async move { future.await.map(Into::into) })) // SHIELD
}

pub fn spawn_count() -> usize {
    SPAWNS.with(|spawns| spawns.borrow().len())
}

pub(crate) fn trace_host_spawns(from: usize, caller: u128, binding: &'static str) { // SHIELD
    SPAWNS.with_borrow_mut(|spawns| { // SHIELD
        for spawn in spawns.iter_mut().skip(from) { // SHIELD
            if spawn.binding_traced || spawn.owner.is_some() { // SHIELD
                continue; // SHIELD
            } // SHIELD
            spawn.binding_traced = true; // SHIELD
            tracing::info!(target: "cotrace::js", ev = "native.op.registered", // SHIELD
                %caller, op = spawn.id, binding); // SHIELD
        } // SHIELD
    }); // SHIELD
}

pub fn attribute_spawns(from: usize, owner: u64) {
    SPAWNS.with(|spawns| {
        for spawn in spawns.borrow_mut().iter_mut().skip(from) {
            spawn.owner.get_or_insert(owner);
        }
    });
}

pub(crate) fn take_unowned(from: usize) -> Vec<(u64, OpFuture)> { // SHIELD
    SPAWNS.with_borrow_mut(|spawns| { // SHIELD
        let added = spawns.split_off(from); // SHIELD
        let (owned, unowned): (Vec<_>, Vec<_>) = added.into_iter().partition(|spawn| spawn.owner.is_some()); // SHIELD
        spawns.extend(owned); // SHIELD
        unowned.into_iter().map(|spawn| (spawn.id, spawn.future)).collect() // SHIELD
    }) // SHIELD
}

pub fn enqueue<T: Into<OpOut>>(
    future: impl Future<Output = Result<T, String>> + Send + 'static,
) -> u64 {
    enqueue_with_lifetime(future, OpLifetime::Handler)
}

pub(crate) fn enqueue_on_own_task<T: Into<OpOut> + Send + 'static>( // SHIELD
    future: impl Future<Output = Result<T, String>> + Send + 'static,
) -> u64 {
    enqueue(on_own_task(future, None)) // SHIELD
} // SHIELD

pub(crate) fn enqueue_on_own_task_at_most<T: Into<OpOut> + Send + 'static>( // SHIELD
    at_most: Duration, // SHIELD
    why: String, // SHIELD
    future: impl Future<Output = Result<T, String>> + Send + 'static,
) -> u64 {
    enqueue(on_own_task(future, Some((at_most, why)))) // SHIELD
} // SHIELD

async fn on_own_task<T: Send + 'static>( // SHIELD
    future: impl Future<Output = Result<T, String>> + Send + 'static,
    at_most: Option<(Duration, String)>, // SHIELD
) -> Result<T, String> { // SHIELD
    struct EndsWithTheOperation(Option<tokio::task::AbortHandle>); // SHIELD
    impl Drop for EndsWithTheOperation { // SHIELD
        fn drop(&mut self) {
            if let Some(task) = &self.0 { // SHIELD
                task.abort(); // SHIELD
            } // SHIELD
        } // SHIELD
    } // SHIELD
    let mut task = spawn(future); // SHIELD
    let mut ends = EndsWithTheOperation(Some(task.inner.abort_handle())); // SHIELD
    let done = match at_most { // SHIELD
        None => task.await, // SHIELD
        Some((at_most, why)) => match tokio::time::timeout(at_most, &mut task).await { // SHIELD
            Ok(done) => done, // SHIELD
            Err(_) => { // SHIELD
                ends.0 = None; // SHIELD
                return Err(why); // SHIELD
            } // SHIELD
        }, // SHIELD
    }; // SHIELD
    done.unwrap_or_else(|died| Err(died.to_string())) // SHIELD
} // SHIELD

pub(crate) fn enqueue_timer<T: Into<OpOut>>( // SHIELD
    timer: Handle, // SHIELD
    lifetime: OpLifetime,
    future: impl Future<Output = Result<T, String>> + Send + 'static,
) -> u64 {
    let id = enqueue_with_lifetime(future, lifetime); // SHIELD
    SPAWNS.with_borrow_mut(|spawns| { // SHIELD
        if let Some(spawn) = spawns.last_mut() { // SHIELD
            spawn.timer = Some(timer); // SHIELD
        } // SHIELD
    }); // SHIELD
    id // SHIELD
} // SHIELD

pub(crate) fn enqueue_invocation<T: Into<OpOut>>( // SHIELD
    future: impl Future<Output = Result<T, String>> + Send + 'static,
) -> u64 {
    enqueue_with_lifetime(future, OpLifetime::Invocation) // SHIELD
}

pub(crate) fn enqueue_io_context<T: Into<OpOut>>(
    future: impl Future<Output = Result<T, String>> + Send + 'static,
) -> u64 {
    enqueue_with_lifetime(future, OpLifetime::IoContext)
}

pub(crate) fn enqueue_unrefed<T: Into<OpOut>>(
    future: impl Future<Output = Result<T, String>> + Send + 'static,
) -> u64 {
    enqueue_with_lifetime(future, OpLifetime::Unrefed)
}

pub(crate) fn enqueue_facet_event( // SHIELD
    caller: Option<u64>, // SHIELD
    at_most: Option<Duration>, // SHIELD
) -> tokio::sync::watch::Sender<()> { // SHIELD
    let (runs, mut over) = tokio::sync::watch::channel(()); // SHIELD
    let from = spawn_count(); // SHIELD
    let over = async move { // SHIELD
        let _ = over.changed().await; // SHIELD
        Ok(Vec::new())
    };
    match at_most { // SHIELD
        None => enqueue_with_lifetime(over, OpLifetime::FacetEvent), // SHIELD
        Some(at_most) => { // SHIELD
            let over = on_own_task(over, Some((at_most, String::new()))); // SHIELD
            enqueue_with_lifetime(over, OpLifetime::FacetEvent) // SHIELD
        } // SHIELD
    }; // SHIELD
    if let Some(caller) = caller { // SHIELD
        attribute_spawns(from, caller); // SHIELD
    } // SHIELD
    runs // SHIELD
} // SHIELD

pub(crate) fn take_spawns() -> Vec<(u64, Option<Handle>, OpFuture)> { // SHIELD
    let taken = SPAWNS.with_borrow_mut(std::mem::take); // SHIELD
    taken.into_iter().map(|spawn| (spawn.id, spawn.timer, spawn.future)).collect() // SHIELD
}

pub fn drain_spawns() -> Vec<(u64, OpFuture, OpLifetime, Option<u64>)> {
    SPAWNS.with(|spawns| {
        spawns
            .borrow_mut()
            .drain(..)
            .map(|spawn| (spawn.id, spawn.future, spawn.lifetime, spawn.owner))
            .collect()
    })
}

pub use crate::__cellobjects_domain_select as select;
pub use crate::__cellobjects_domain_select_biased as select_biased;
