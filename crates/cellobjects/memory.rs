// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! What the process holds, and how much of that a cell actually holds.
//!
//! Process RSS and cgroup memory answer different questions. RSS describes the
//! process, while `memory.current` is the complete charge that the kernel
//! constrains. `memory.stat` identifies inactive file pages that the kernel can
//! reclaim, so the ordinary pressure measurement does not treat that cache as
//! a cell working set. [`sample`] obtains the measurements in one sampling
//! turn and keeps their relationship intact.

/// A memory sample from one sampling turn.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Sample {
    pub rss_bytes: u64,
    pub in_use_bytes: u64,
    pub cgroup_working_set_bytes: Option<u64>,
    pub cgroup_current_bytes: Option<u64>,
}

/// The resident set size and the memory a cell holds, together.
pub fn sample() -> Sample {
    let rss_bytes = resident_bytes();
    let cgroup = cgroup_memory();
    Sample {
        rss_bytes,
        in_use_bytes: rss_bytes.saturating_sub(allocator_slack_bytes()),
        cgroup_working_set_bytes: cgroup.map(|memory| memory.working_set_bytes),
        cgroup_current_bytes: cgroup.map(|memory| memory.current_bytes),
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct CgroupMemory {
    current_bytes: u64,
    working_set_bytes: u64,
}

#[cfg(target_os = "linux")]
#[allow(clippy::disallowed_methods)] // cgroup files are kernel telemetry.
fn cgroup_memory() -> Option<CgroupMemory> {
    for (current_path, stat_path, inactive_key) in [
        (
            "/sys/fs/cgroup/memory.current",
            "/sys/fs/cgroup/memory.stat",
            "inactive_file",
        ),
        (
            "/sys/fs/cgroup/memory/memory.usage_in_bytes",
            "/sys/fs/cgroup/memory/memory.stat",
            "total_inactive_file",
        ),
    ] {
        let Ok(current) = std::fs::read_to_string(current_path) else {
            continue;
        };
        let Some(current_bytes) = current.trim().parse::<u64>().ok() else {
            continue;
        };
        let stat = std::fs::read_to_string(stat_path).unwrap_or_default();
        return Some(cgroup_memory_from_stat(current_bytes, &stat, inactive_key));
    }
    None
}

#[cfg(not(target_os = "linux"))]
fn cgroup_memory() -> Option<CgroupMemory> {
    None
}

#[cfg(any(target_os = "linux", all(test, cellobjects_internal_tests)))]
fn memory_stat_value(stat: &str, key: &str) -> Option<u64> {
    stat.lines().find_map(|line| {
        let mut fields = line.split_whitespace();
        (fields.next()? == key)
            .then(|| fields.next()?.parse::<u64>().ok())
            .flatten()
    })
}

#[cfg(any(target_os = "linux", all(test, cellobjects_internal_tests)))]
fn cgroup_memory_from_stat(current_bytes: u64, stat: &str, inactive_key: &str) -> CgroupMemory {
    let inactive_file_bytes = memory_stat_value(stat, inactive_key)
        .or_else(|| {
            (inactive_key == "total_inactive_file")
                .then(|| memory_stat_value(stat, "inactive_file"))
                .flatten()
        })
        .unwrap_or_default();
    CgroupMemory {
        current_bytes,
        // The files are separate kernel snapshots. If the inactive charge
        // races above the earlier current charge, using zero would hide all
        // active memory from the ordinary pressure and rollout gates.
        working_set_bytes: current_bytes
            .checked_sub(inactive_file_bytes)
            .unwrap_or(current_bytes),
    }
}

/// The active memory-cgroup limit. `None` means that no finite cgroup limit is
/// readable, so the caller must use the host memory size.
#[cfg(target_os = "linux")]
#[allow(clippy::disallowed_methods)] // cgroup files are kernel telemetry.
pub(crate) fn cgroup_limit_bytes() -> Option<u64> {
    for path in [
        "/sys/fs/cgroup/memory.max",
        "/sys/fs/cgroup/memory/memory.limit_in_bytes",
    ] {
        if let Ok(raw) = std::fs::read_to_string(path) {
            if let Ok(limit) = raw.trim().parse::<u64>() {
                // cgroup v1 reports "no limit" as a huge page-rounded value.
                if limit < (1 << 50) {
                    return Some(limit);
                }
            }
        }
    }
    None
}

#[cfg(target_os = "linux")]
#[allow(clippy::disallowed_methods)] // `/proc` is host telemetry, not node storage.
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

#[cfg(target_os = "macos")]
pub fn resident_bytes() -> u64 {
    let mut info: libc::proc_taskinfo = unsafe { std::mem::zeroed() };
    let size = std::mem::size_of::<libc::proc_taskinfo>() as libc::c_int;
    let got = unsafe {
        libc::proc_pidinfo(
            // This samples the actual process RSS, so it needs the real host pid.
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

/// The pages jemalloc holds but nothing uses: `stats.resident` less
/// `stats.allocated`. The statistics are cached, so the epoch must advance
/// first. A failure gives zero, which makes the sample equal to RSS.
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

/// The allocator's own view of the heap, for `/state`.
///
/// RSS and `in_use_bytes` cannot say whether memory belongs to Rust or to
/// V8: V8 maps its heaps itself, so both counts include it. `allocated` is
/// what Rust code holds right now, `active` adds the pages jemalloc has
/// given to size classes, `resident` adds the dirty pages it keeps for
/// reuse, and `mapped` and `retained` are its address space. The residual
/// a hibernated cell leaves (about 160 KB on GCE, measured 2026-09-03)
/// is in `allocated` if it is a Rust structure and outside it if it is not.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize)]
pub struct AllocatorStats {
    pub allocated_bytes: u64,
    pub active_bytes: u64,
    pub resident_bytes: u64,
    pub mapped_bytes: u64,
    pub retained_bytes: u64,
}

/// The allocator statistics after one epoch advance, or `None` when jemalloc
/// cannot answer, so a broken allocator does not break `/state`.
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

/// The C allocator's own view of its heap, for `/state`, on Linux only.
///
/// Rust allocates through jemalloc, but SQLite and V8's C++ side allocate
/// through the system allocator, and glibc keeps a freed chunk in its
/// arena until the top of that arena is free. `in_use` is what those
/// callers hold and `free` is what glibc keeps for them; RSS counts both.
/// The residual a hibernated cell left on GCE (2026-09-03) survived
/// every isolate being freed, so this is the counter that decides whether
/// it is glibc retention.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize)]
pub struct LibcMallocStats {
    pub in_use_bytes: u64,
    pub free_bytes: u64,
    pub mmap_bytes: u64,
    pub arena_bytes: u64,
}

#[cfg(target_os = "linux")]
pub fn libc_malloc_stats() -> Option<LibcMallocStats> {
    // `mallinfo2` exists from glibc 2.33, and the release binaries link
    // against 2.31, so the symbol is resolved at run time: a node on an
    // older libc reports null instead of the binary failing to link. The
    // older `mallinfo` is not a fallback, because its fields are `int` and
    // wrap above 2 GiB, which a 16 GB node reaches.
    // SAFETY: `dlsym` on the default namespace takes a C string; the symbol
    // has the documented signature, reads allocator statistics, and takes
    // no pointer.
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

/// Growth of the C allocator's free lists since the last trim that earns
/// another one. A trim walks every free chunk of every arena, so it is not
/// worth running for the churn of ordinary requests; 32 MiB is about a
/// hundred evicted cells' storage caches, so a node hibernating cells
/// trims within seconds of the first batch and a busy node with nothing
/// freed never does.
const C_HEAP_TRIM_THRESHOLD_BYTES: u64 = 32 << 20;

/// The free-list size at the last trim, lowered whenever the lists shrink
/// below it, so a trim answers memory freed since then and not the chunks a
/// previous trim already gave back: `mallinfo2` keeps counting a trimmed
/// chunk as free, because trimming decommits its pages and does not take it
/// off the list.
static C_HEAP_FREE_AT_TRIM: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Give the kernel the pages the C allocator keeps for memory that SQLite
/// and V8's C++ side freed, once enough has been freed since the last time.
///
/// glibc keeps a freed chunk in its arena until the top of that arena is
/// free, and a cell's storage is freed in the middle of an arena when the
/// cell stops. Every eviction therefore left about 300 KB on glibc's free
/// lists: with 5,000 cells hibernated a node held 1.5 GB there and reported
/// 1.6 GB of RSS, and one trim took it to 126 MB (GCE, 2026-09-04).
/// jemalloc's background thread already does this for the Rust heap.
///
/// Returns the free-list size that earned the trim, for the log. The sample
/// that follows sees the node without the retained pages, so the pressure
/// classifier measures cells and not the allocator.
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
    // SAFETY: `malloc_trim` takes a pad size and touches only the
    // allocator's own bookkeeping.
    unsafe {
        libc::malloc_trim(0);
    }
}

#[cfg(not(target_os = "linux"))]
fn trim_c_heap() {}

/// Trim the C heap once
/// the process has gone quiet, whatever the free lists say.
///
/// `trim_c_heap_if_retained` trims only after 32 MiB of new free-list growth.
/// At about 300 KB per evicted cell that is a hundred evictions, so a small
/// node that unloads a few dozen cells and then goes quiet keeps their freed
/// pages resident for as long as it stays quiet. This trims after
/// `IDLE_TICKS` quiet samples that follow any busy one, and again every
/// `IDLE_RETRIM_TICKS` samples while the process stays quiet.
///
/// Backoff (2026-11-03): every trim walks all of glibc's free chunks with
/// the arena lock held, also when there is nothing left to give back (about
/// 25-30 ms at 1.5 GiB of fragmented free memory, during which a thread
/// allocating from that arena waits). So while trims return less than
/// `FRUITFUL_TRIM_BYTES`, the retrim period doubles, up to
/// `IDLE_RETRIM_MAX_TICKS`; a trim that returns more, or a busy sample,
/// puts it back to `IDLE_RETRIM_TICKS`. The trim after a busy spell is not
/// delayed.
///
/// Measured in an allocator study (variant E2; a two-cycle pilot, not a soak):
/// idle anonymous memory after every cell was evicted, three measurements,
/// 122/167/194 MiB stock against 96/116/120 MiB with this trim. It was the
/// lowest of the eight variants tried, and needs no allocator change.
#[cfg(feature = "trim-on-idle")]
#[derive(Debug, Default)]
pub struct IdleTrim {
    idle_ticks: u32,
    ticks_since_trim: u32,
    busy_since_trim: bool,
    /// The trim's own CPU time lands in the next sample. Counting it as
    /// busy would schedule another trim `IDLE_TICKS` later, every time.
    skip_next: bool,
    /// Trims in a row that returned less than `FRUITFUL_TRIM_BYTES`, at most
    /// `MAX_BACKOFF`: the retrim period is `IDLE_RETRIM_TICKS` doubled this
    /// many times, capped at `IDLE_RETRIM_MAX_TICKS`.
    backoff: u32,
}

#[cfg(feature = "trim-on-idle")]
impl IdleTrim {
    /// Under 5% of one core counts as quiet (`cpu_percent_x100` is 10,000 for
    /// one core, `host_services::ProcessLoadSampler`).
    const IDLE_CPU_X100: u64 = 500;
    /// Quiet samples (one per `LOAD_SAMPLE_PERIOD`, 1 s) before a trim.
    const IDLE_TICKS: u32 = 10;
    /// While quiet, trim again after this many samples.
    const IDLE_RETRIM_TICKS: u32 = 60;
    /// The longest retrim period the backoff reaches: 30 min.
    const IDLE_RETRIM_MAX_TICKS: u32 = 1_800;
    /// 60 doubled five times passes the cap, so more doublings change nothing.
    const MAX_BACKOFF: u32 = 5;
    /// A trim that gave back less RSS than this is fruitless: the next
    /// retrim waits twice as long.
    pub const FRUITFUL_TRIM_BYTES: u64 = 1 << 20;

    /// Samples between retrims while quiet, after the backoff.
    fn retrim_ticks(&self) -> u32 {
        (Self::IDLE_RETRIM_TICKS << self.backoff.min(Self::MAX_BACKOFF))
            .min(Self::IDLE_RETRIM_MAX_TICKS)
    }

    /// Feeds one load sample; true when a trim is due now.
    pub fn observe(&mut self, cpu_percent_x100: u64) -> bool {
        self.ticks_since_trim = self.ticks_since_trim.saturating_add(1);
        if std::mem::take(&mut self.skip_next) {
            return false;
        }
        if cpu_percent_x100 >= Self::IDLE_CPU_X100 {
            self.idle_ticks = 0;
            self.busy_since_trim = true;
            // Work may have freed memory: retrim at the normal pace again.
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

    /// Feeds back the RSS the trim `observe` asked for gave back. Less than
    /// `FRUITFUL_TRIM_BYTES` doubles the retrim period (up to 30 min); more
    /// resets it. A trim whose result never arrives changes nothing.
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

/// The idle trim itself: `malloc_trim(0)` on every arena. Runs on a blocking
/// thread. Logged at INFO when it gave back at least 1 MiB of RSS, otherwise
/// at DEBUG, so a node that stays quiet does not log every minute. Returns
/// the RSS it gave back, for [`IdleTrim::trimmed`].
#[cfg(feature = "trim-on-idle")]
pub fn trim_c_heap_on_idle() -> u64 {
    let before = libc_malloc_stats();
    let rss_before = resident_bytes();
    let started_ms = crate::asyncrt::mono_ms();
    trim_c_heap();
    let elapsed_ms = crate::asyncrt::mono_ms().saturating_sub(started_ms);
    let rss_after = resident_bytes();
    if let Some(stats) = before {
        // As in `trim_c_heap_if_retained`: the threshold trim measures growth
        // from what this trim saw.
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

#[cfg(all(test, feature = "trim-on-idle"))]
mod idle_trim_tests {
    use super::IdleTrim;

    const BUSY: u64 = IdleTrim::IDLE_CPU_X100;
    const QUIET: u64 = 0;

    /// The sample numbers (1-based) at which `observe` asked for a trim.
    fn trims(samples: impl IntoIterator<Item = u64>) -> Vec<usize> {
        let mut idle = IdleTrim::default();
        samples
            .into_iter()
            .enumerate()
            .filter_map(|(i, cpu)| idle.observe(cpu).then_some(i + 1))
            .collect()
    }

    #[test]
    fn trims_ten_quiet_samples_after_busy() {
        let samples = std::iter::repeat_n(BUSY, 5).chain(std::iter::repeat_n(QUIET, 30));
        assert_eq!(trims(samples), vec![15]);
    }

    #[test]
    fn retrims_every_sixty_samples_while_quiet() {
        let samples = std::iter::once(BUSY).chain(std::iter::repeat_n(QUIET, 200));
        assert_eq!(trims(samples), vec![11, 71, 131, 191]);
    }

    #[test]
    fn never_trims_while_busy() {
        assert_eq!(trims(std::iter::repeat_n(BUSY, 500)), Vec::<usize>::new());
        assert_eq!(
            trims(std::iter::repeat_n(u64::MAX, 500)),
            Vec::<usize>::new()
        );
    }

    #[test]
    fn exactly_the_threshold_counts_as_busy() {
        let samples = std::iter::repeat_n(BUSY, 3).chain(std::iter::repeat_n(BUSY - 1, 10));
        assert_eq!(trims(samples), vec![13]);
    }

    #[test]
    fn a_busy_blip_restarts_the_quiet_count() {
        // Quiet 9, busy 1, again and again: never ten quiet samples in a row.
        let pattern = std::iter::repeat_n(QUIET, 9).chain(std::iter::once(BUSY));
        let samples: Vec<u64> = std::iter::repeat_n(pattern, 30).flatten().collect();
        assert_eq!(trims(samples), Vec::<usize>::new());
    }

    #[test]
    fn quiet_from_start_waits_for_the_retrim_period() {
        // No busy sample yet, so nothing to give back from work: only the
        // periodic trim applies.
        assert_eq!(trims(std::iter::repeat_n(QUIET, 130)), vec![60, 120]);
    }

    #[test]
    fn the_sample_after_a_trim_is_ignored() {
        // The trim's own CPU shows up in the next sample; it must not count
        // as busy and schedule another trim ten samples later.
        let samples = std::iter::once(BUSY)
            .chain(std::iter::repeat_n(QUIET, 10))
            .chain(std::iter::once(BUSY))
            .chain(std::iter::repeat_n(QUIET, 20));
        assert_eq!(trims(samples), vec![11]);
        // Busy two samples after the trim does count.
        let samples = std::iter::once(BUSY)
            .chain(std::iter::repeat_n(QUIET, 11))
            .chain(std::iter::once(BUSY))
            .chain(std::iter::repeat_n(QUIET, 10));
        assert_eq!(trims(samples), vec![11, 23]);
    }

    // ---- backoff (2026-11-03) ----------------------------------------------

    const MIB: u64 = 1 << 20;

    /// As `trims`, but every trim reports `returned(k)` bytes given back,
    /// `k` = 0 for the first trim.
    fn trims_returning(
        samples: impl IntoIterator<Item = u64>,
        mut returned: impl FnMut(usize) -> u64,
    ) -> Vec<usize> {
        let mut idle = IdleTrim::default();
        let mut at = Vec::new();
        for (i, cpu) in samples.into_iter().enumerate() {
            if idle.observe(cpu) {
                idle.trimmed(returned(at.len()));
                at.push(i + 1);
            }
        }
        at
    }

    fn gaps(at: &[usize]) -> Vec<usize> {
        at.windows(2).map(|pair| pair[1] - pair[0]).collect()
    }

    #[test]
    fn backs_off_while_trims_return_little() {
        let samples = std::iter::once(BUSY).chain(std::iter::repeat_n(QUIET, 4_000));
        assert_eq!(
            trims_returning(samples, |_| 0),
            vec![11, 131, 371, 851, 1811, 3611]
        );
    }

    #[test]
    fn fruitful_trims_keep_the_sixty_sample_period() {
        let samples = || std::iter::once(BUSY).chain(std::iter::repeat_n(QUIET, 200));
        assert_eq!(
            trims_returning(samples(), |_| 5 * MIB),
            vec![11, 71, 131, 191]
        );
        // Exactly one MiB is fruitful; one byte less is not.
        assert_eq!(trims_returning(samples(), |_| MIB), vec![11, 71, 131, 191]);
        assert_eq!(trims_returning(samples(), |_| MIB - 1), vec![11, 131]);
        // The largest report there is resets, no overflow.
        assert_eq!(
            trims_returning(samples(), |_| u64::MAX),
            vec![11, 71, 131, 191]
        );
    }

    #[test]
    fn the_backoff_stops_at_thirty_minutes() {
        // Quiet from the start, for 55 hours of samples: the period climbs
        // to 1800 and stays there.
        let at = trims_returning(std::iter::repeat_n(QUIET, 200_000), |_| 0);
        assert_eq!(&at[..2], &[60, 180]);
        let gaps = gaps(&at);
        assert_eq!(&gaps[..5], &[120, 240, 480, 960, 1_800]);
        assert!(gaps[4..].iter().all(|&gap| gap == 1_800), "{gaps:?}");
        assert_eq!(at.len(), 115);
    }

    #[test]
    fn a_fruitful_trim_resets_the_backoff() {
        let samples = std::iter::once(BUSY).chain(std::iter::repeat_n(QUIET, 1_100));
        // Three fruitless trims, one that returns 1 MiB, then fruitless again.
        let at = trims_returning(samples, |k| if k == 3 { MIB } else { 0 });
        assert_eq!(at, vec![11, 131, 371, 851, 911, 1031]);
    }

    #[test]
    fn a_busy_sample_resets_the_backoff() {
        // Backed off to 960 by sample 851, then one busy sample at 902.
        let samples = std::iter::once(BUSY)
            .chain(std::iter::repeat_n(QUIET, 900))
            .chain(std::iter::once(BUSY))
            .chain(std::iter::repeat_n(QUIET, 400));
        let at = trims_returning(samples, |_| 0);
        // The trim after the busy sample still comes 10 samples later, and
        // the retrims after it start again from 120, not from 1800.
        assert_eq!(at, vec![11, 131, 371, 851, 912, 1032, 1272]);
    }

    #[test]
    fn the_trims_own_cpu_does_not_reset_the_backoff() {
        // The sample right after each trim is busy (the trim's own CPU);
        // IdleTrim ignores it, so the backoff keeps climbing.
        let mut idle = IdleTrim::default();
        let mut at = Vec::new();
        let mut after_trim = false;
        for i in 0..4_001 {
            let cpu = if i == 0 || after_trim { BUSY } else { QUIET };
            after_trim = idle.observe(cpu);
            if after_trim {
                idle.trimmed(0);
                at.push(i + 1);
            }
        }
        assert_eq!(at, vec![11, 131, 371, 851, 1811, 3611]);
    }

    #[test]
    fn an_unreported_trim_leaves_the_period_alone() {
        // Only the second trim's result arrives (fruitless); the others
        // (a failed blocking task) change nothing.
        let mut idle = IdleTrim::default();
        let mut at = Vec::new();
        let samples = std::iter::once(BUSY).chain(std::iter::repeat_n(QUIET, 400));
        for (i, cpu) in samples.enumerate() {
            if idle.observe(cpu) {
                if at.len() == 1 {
                    idle.trimmed(0);
                }
                at.push(i + 1);
            }
        }
        assert_eq!(at, vec![11, 71, 191, 311]);
    }
}

/// Ask jemalloc to give freed pages back on a timer. Its 10-second decay runs
/// only when a thread next calls the allocator, which a node that just shed its
/// working set does not do. This repairs what RSS reports, not the decision.
///
/// macOS has no background thread, so the failure is expected there and is
/// logged rather than raised. It matters to an operator: without the thread,
/// retention is never purged, and the absolute cap in `PressureConfig` is the
/// only thing between the process and a kill by the operating system.
pub fn tune_allocator() {
    if let Err(error) = tikv_jemalloc_ctl::background_thread::write(true) {
        tracing::warn!(
            %error,
            "the allocator will not run a background thread, so freed pages \
             return only when a thread allocates again"
        );
    }
}

#[cfg(all(test, cellobjects_internal_tests))]
mod internal_tests {
    include!(env!("CELLOBJECTS_INTERNAL_MEMORY_TESTS"));
}
