// Lines that end in "SHIELD" are new or changed by Reactive Technologies LLC,
// Copyright 2026. What is new in them is under the PolyForm Shield License 1.0.0
// only: see LICENSE at the top of the repository. The other lines stay under the
// licenses that NOTICE and THIRD-PARTY-NOTICES.txt name.

#[cfg(target_os = "linux")]
#[allow(clippy::disallowed_methods)]
pub fn resident_bytes() -> u64 {
    std::fs::read_to_string("/proc/self/statm")
        .ok()
        .and_then(|statm| statm.split_whitespace().nth(1)?.parse::<u64>().ok())
        .map(|pages| pages.saturating_mul(page_size()))
        .unwrap_or(0)
}

#[cfg(target_os = "linux")]
fn page_size() -> u64 {
    let size = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
    u64::try_from(size).ok().filter(|s| *s > 0).unwrap_or(4_096)
}

#[allow(clippy::disallowed_methods)]
pub fn left_bytes() -> Option<usize> { // SHIELD
    fn number(path: &str, name: &str) -> Option<usize> { // SHIELD
        let text = std::fs::read_to_string(path).ok()?; // SHIELD
        text.lines().find_map(|line| line.strip_prefix(name))?.split_whitespace().next()?.parse().ok() // SHIELD
    } // SHIELD
    let mut left = number("/proc/meminfo", "MemAvailable:")?.saturating_mul(1024); // SHIELD
    let groups = std::fs::read_to_string("/proc/self/cgroup").unwrap_or_default(); // SHIELD
    let own = groups.lines().find_map(|line| line.strip_prefix("0::")).unwrap_or("/"); // SHIELD
    for group in std::path::Path::new(own).ancestors() { // SHIELD
        let file = |name: &str, line: &str| number(&format!("/sys/fs/cgroup{}/{name}", group.display()), line); // SHIELD
        if let (Some(most), Some(holds)) = (file("memory.max", ""), file("memory.current", "")) { // SHIELD
            let files = file("memory.stat", "inactive_file ").unwrap_or(0); // SHIELD
            left = left.min(most.saturating_sub(holds.saturating_sub(files))); // SHIELD
        } // SHIELD
    } // SHIELD
    Some(left) // SHIELD
}

#[cfg(target_os = "macos")]
pub fn resident_bytes() -> u64 {
    let mut info: libc::proc_taskinfo = unsafe { std::mem::zeroed() };
    let size = std::mem::size_of::<libc::proc_taskinfo>() as libc::c_int;
    let got = unsafe {
        libc::proc_pidinfo(
            libc::getpid(),
            libc::PROC_PIDTASKINFO,
            0,
            (&raw mut info).cast(),
            size,
        )
    };
    if got == size {
        info.pti_resident_size
    } else {
        0
    }
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
pub fn resident_bytes() -> u64 {
    0
}

pub fn allocator_slack_bytes() -> u64 {
    if tikv_jemalloc_ctl::epoch::advance().is_err() {
        return 0;
    }
    let Ok(resident) = tikv_jemalloc_ctl::stats::resident::read() else {
        return 0;
    };
    let Ok(allocated) = tikv_jemalloc_ctl::stats::allocated::read() else {
        return 0;
    };
    (resident as u64).saturating_sub(allocated as u64)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize)]
pub struct AllocatorStats {
    pub allocated_bytes: u64,
    pub active_bytes: u64,
    pub resident_bytes: u64,
    pub mapped_bytes: u64,
    pub retained_bytes: u64,
}

pub fn allocator_stats() -> Option<AllocatorStats> {
    tikv_jemalloc_ctl::epoch::advance().ok()?;
    Some(AllocatorStats {
        allocated_bytes: tikv_jemalloc_ctl::stats::allocated::read().ok()? as u64,
        active_bytes: tikv_jemalloc_ctl::stats::active::read().ok()? as u64,
        resident_bytes: tikv_jemalloc_ctl::stats::resident::read().ok()? as u64,
        mapped_bytes: tikv_jemalloc_ctl::stats::mapped::read().ok()? as u64,
        retained_bytes: tikv_jemalloc_ctl::stats::retained::read().ok()? as u64,
    })
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize)]
pub struct LibcMallocStats {
    pub in_use_bytes: u64,
    pub free_bytes: u64,
    pub mmap_bytes: u64,
    pub arena_bytes: u64,
}

#[cfg(target_os = "linux")]
pub fn libc_malloc_stats() -> Option<LibcMallocStats> {
    let info = unsafe {
        let symbol = libc::dlsym(libc::RTLD_DEFAULT, c"mallinfo2".as_ptr());
        if symbol.is_null() {
            return None;
        }
        let mallinfo2: unsafe extern "C" fn() -> libc::mallinfo2 = std::mem::transmute(symbol);
        mallinfo2()
    };
    Some(LibcMallocStats {
        in_use_bytes: info.uordblks as u64,
        free_bytes: info.fordblks as u64,
        mmap_bytes: info.hblkhd as u64,
        arena_bytes: info.arena as u64,
    })
}

#[cfg(not(target_os = "linux"))]
pub fn libc_malloc_stats() -> Option<LibcMallocStats> {
    None
}

const C_HEAP_TRIM_THRESHOLD_BYTES: u64 = 32 << 20;

static C_HEAP_FREE_AT_TRIM: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

pub fn trim_c_heap_if_retained() -> Option<u64> {
    use std::sync::atomic::Ordering;
    let free_bytes = libc_malloc_stats()?.free_bytes;
    let floor = C_HEAP_FREE_AT_TRIM
        .fetch_min(free_bytes, Ordering::Relaxed)
        .min(free_bytes);
    if free_bytes.saturating_sub(floor) < C_HEAP_TRIM_THRESHOLD_BYTES {
        return None;
    }
    let started_ms = crate::asyncrt::mono_ms();
    trim_c_heap();
    C_HEAP_FREE_AT_TRIM.store(free_bytes, Ordering::Relaxed);
    tracing::debug!(
        event = "c_heap_trimmed",
        free_bytes,
        elapsed_ms = crate::asyncrt::mono_ms().saturating_sub(started_ms),
        "returned the C allocator's retained free pages to the kernel"
    );
    Some(free_bytes)
}

#[cfg(target_os = "linux")]
fn trim_c_heap() {
    unsafe {
        libc::malloc_trim(0);
    }
}

#[cfg(not(target_os = "linux"))]
fn trim_c_heap() {}

#[cfg(feature = "trim-on-idle")]
#[derive(Debug, Default)]
pub struct IdleTrim {
    idle_ticks: u32,
    ticks_since_trim: u32,
    busy_since_trim: bool,
    skip_next: bool,
    backoff: u32,
}

#[cfg(feature = "trim-on-idle")]
impl IdleTrim {
    const IDLE_CPU_X100: u64 = 500;
    const IDLE_TICKS: u32 = 10;
    const IDLE_RETRIM_TICKS: u32 = 60;
    const IDLE_RETRIM_MAX_TICKS: u32 = 1_800;
    const MAX_BACKOFF: u32 = 5;
    pub const FRUITFUL_TRIM_BYTES: u64 = 1 << 20;

    fn retrim_ticks(&self) -> u32 {
        (Self::IDLE_RETRIM_TICKS << self.backoff.min(Self::MAX_BACKOFF))
            .min(Self::IDLE_RETRIM_MAX_TICKS)
    }

    pub fn observe(&mut self, cpu_percent_x100: u64) -> bool {
        self.ticks_since_trim = self.ticks_since_trim.saturating_add(1);
        if std::mem::take(&mut self.skip_next) {
            return false;
        }
        if cpu_percent_x100 >= Self::IDLE_CPU_X100 {
            self.idle_ticks = 0;
            self.busy_since_trim = true;
            self.backoff = 0;
            return false;
        }
        self.idle_ticks = self.idle_ticks.saturating_add(1);
        if self.idle_ticks < Self::IDLE_TICKS {
            return false;
        }
        if self.busy_since_trim || self.ticks_since_trim >= self.retrim_ticks() {
            self.busy_since_trim = false;
            self.ticks_since_trim = 0;
            self.skip_next = true;
            return true;
        }
        false
    }

    pub fn trimmed(&mut self, returned_bytes: u64) {
        let before = self.retrim_ticks();
        self.backoff = if returned_bytes >= Self::FRUITFUL_TRIM_BYTES {
            0
        } else {
            self.backoff.saturating_add(1).min(Self::MAX_BACKOFF)
        };
        let next_retrim_s = self.retrim_ticks();
        if next_retrim_s != before {
            tracing::debug!(
                event = "c_heap_idle_retrim_period",
                returned_bytes,
                next_retrim_s,
                "idle trim: retrim period changed"
            );
        }
    }
}

#[cfg(feature = "trim-on-idle")]
pub fn trim_c_heap_on_idle() -> u64 {
    let before = libc_malloc_stats();
    let rss_before = resident_bytes();
    let started_ms = crate::asyncrt::mono_ms();
    trim_c_heap();
    let elapsed_ms = crate::asyncrt::mono_ms().saturating_sub(started_ms);
    let rss_after = resident_bytes();
    if let Some(stats) = before {
        C_HEAP_FREE_AT_TRIM.store(stats.free_bytes, std::sync::atomic::Ordering::Relaxed);
    }
    let free_bytes = before.map(|stats| stats.free_bytes).unwrap_or_default();
    let returned = rss_before.saturating_sub(rss_after);
    if returned >= IdleTrim::FRUITFUL_TRIM_BYTES {
        tracing::info!(
            event = "c_heap_trimmed_idle",
            free_bytes,
            rss_before,
            rss_after,
            elapsed_ms,
            "idle: returned the C allocator's free pages to the kernel"
        );
    } else {
        tracing::debug!(
            event = "c_heap_trimmed_idle",
            free_bytes,
            rss_before,
            rss_after,
            elapsed_ms,
            "idle: returned the C allocator's free pages to the kernel"
        );
    }
    returned
}


pub fn tune_allocator() {
    if let Err(error) = tikv_jemalloc_ctl::background_thread::write(true) {
        tracing::warn!(
            %error,
            "the allocator will not run a background thread, so freed pages \
             return only when a thread allocates again"
        );
    }
}
