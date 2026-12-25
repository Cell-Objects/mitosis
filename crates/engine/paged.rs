use std::collections::HashMap;
use std::collections::VecDeque;
use std::path::Path;
use std::path::PathBuf;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::sync::mpsc;
use std::sync::Arc;
use std::sync::Condvar;
use std::sync::Mutex;
use std::sync::MutexGuard;
use std::time::Duration;

use cellobjects_engine_wire::conn::bounded_error as error;
use cellobjects_engine_wire::conn::Conn;
use cellobjects_engine_wire::conn::EngineSide;
use cellobjects_engine_wire::v1;
use cellobjects_engine_wire::v1::from_engine::Msg as FromMsg;
use cellobjects_engine_wire::v1::to_engine::Msg as ToMsg;
use cellobjects_ltx::paged_vfs;
use cellobjects_ltx::paged_vfs::PageReader;

const WINDOW_BYTES: u64 = 1024 * 1024;

const WINDOW_PAGES: usize = 1024;

const KEEP_BYTES: u64 = 16 * 1024 * 1024;

const FILL_STEP_PAGES: u32 = 256;

const FILL_NAP: Duration = Duration::from_millis(50);

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

pub type Fetch = Arc<dyn Fn(u32, u64, u64) -> Result<Vec<u8>, String> + Send + Sync>;

struct Run {
    first_page: u32,
    count: u32,
    object: u32,
    offset: u64,
    len: u64,
    starts: Mutex<Vec<u64>>,
}

pub struct RunReader {
    page_size: u32,
    commit: u32,
    runs: Vec<Run>,
    fetch: Fetch,
    faults: AtomicU64,
}

impl RunReader {
    pub fn new(
        page_size: u32,
        commit: u32,
        objects: usize,
        map: &[v1::PageRun],
        fetch: Fetch,
    ) -> Result<Self, String> {
        if !cellobjects_ltx::ltx::is_valid_page_size(page_size) {
            return Err(format!("{page_size} is not a page size"));
        }
        let mut runs = Vec::with_capacity(map.len());
        let mut next_free = 1u64;
        for (at, run) in map.iter().enumerate() {
            let last = u64::from(run.first_page) + u64::from(run.page_count);
            if run.page_count == 0 || run.len == 0 {
                return Err(format!("page run {at} is empty"));
            }
            if u64::from(run.first_page) < next_free {
                return Err(format!(
                    "page run {at} starts at page {}, at or before the run before it",
                    run.first_page
                ));
            }
            if last - 1 > u64::from(commit) {
                return Err(format!(
                    "page run {at} ends at page {}, the cut has {commit}",
                    last - 1
                ));
            }
            if run.object as usize >= objects {
                return Err(format!(
                    "page run {at} names object {} of {objects}",
                    run.object
                ));
            }
            if run.offset.checked_add(run.len).is_none() {
                return Err(format!("page run {at} ends past any object"));
            }
            next_free = last;
            runs.push(Run {
                first_page: run.first_page,
                count: run.page_count,
                object: run.object,
                offset: run.offset,
                len: run.len,
                starts: Mutex::new(vec![0]),
            });
        }
        Ok(Self {
            page_size,
            commit,
            runs,
            fetch,
            faults: AtomicU64::new(0),
        })
    }

    fn run_of(&self, pgno: u32) -> Option<&Run> {
        let after = self.runs.partition_point(|run| run.first_page <= pgno);
        let run = self.runs.get(after.checked_sub(1)?)?;
        (pgno - run.first_page < run.count).then_some(run)
    }

    fn read(&self, run: &Run, pgno: u32) -> Result<Vec<(u32, Vec<u8>)>, String> {
        let wanted = (pgno - run.first_page) as usize;
        let keep = ((KEEP_BYTES / u64::from(self.page_size)) as usize).max(1);
        let mut kept: VecDeque<(u32, Vec<u8>)> = VecDeque::new();
        loop {
            let (from, start) = {
                let starts = lock(&run.starts);
                let from = wanted.min(starts.len() - 1);
                (from, starts[from])
            };
            if start >= run.len {
                return Err(format!(
                    "the run of page {} ends before page {pgno}",
                    run.first_page
                ));
            }
            let len = (run.len - start).min(WINDOW_BYTES);
            let bytes = (self.fetch)(run.object, run.offset + start, len)?;
            if bytes.len() as u64 != len {
                return Err(format!(
                    "object {} gave {} of {len} bytes at {}",
                    run.object,
                    bytes.len(),
                    run.offset + start
                ));
            }
            let mut found = vec![];
            let mut at = 0usize;
            let mut frame = from;
            let mut tail = 0usize;
            while frame < run.count as usize && at < bytes.len() && tail < keep.min(WINDOW_PAGES) {
                let Ok((number, page, length)) =
                    cellobjects_ltx::paged::decode_page_frame_at(&bytes[at..], self.page_size)
                else {
                    break;
                };
                let expected = run.first_page + frame as u32;
                if number != expected {
                    return Err(format!(
                        "object {} holds page {number} where the map says {expected}",
                        run.object
                    ));
                }
                at += length;
                frame += 1;
                found.push(start + at as u64);
                if frame > wanted {
                    tail += 1;
                }
                kept.push_back((number, page));
                if kept.len() > keep {
                    kept.pop_front();
                }
            }
            if found.is_empty() {
                return Err(format!(
                    "object {} holds no page frame at {}",
                    run.object,
                    run.offset + start
                ));
            }
            {
                let mut starts = lock(&run.starts);
                for (nth, end) in found.iter().enumerate() {
                    if starts.len() == from + nth + 1 && starts.len() < run.count as usize {
                        starts.push(*end);
                    }
                }
            }
            if let Some(first) = kept.iter().position(|(number, _)| *number == pgno) {
                kept.rotate_left(first);
                return Ok(kept.into());
            }
        }
    }
}

impl PageReader for RunReader {
    fn page_size(&self) -> u32 {
        self.page_size
    }

    fn commit(&self) -> u32 {
        self.commit
    }

    fn read_run(&self, pgno: u32) -> cellobjects_ltx::Result<Vec<(u32, Vec<u8>)>> {
        let Some(run) = self.run_of(pgno) else {
            return Ok(Vec::new());
        };
        self.faults.fetch_add(1, Ordering::Relaxed);
        self.read(run, pgno).map_err(|failure| {
            tracing::warn!(event = "page_fault_failed", pgno, %failure);
            cellobjects_ltx::Error::Io(std::io::Error::other(failure))
        })
    }

    fn faults(&self) -> u64 {
        self.faults.load(Ordering::Relaxed)
    }
}

pub fn fetch_through_node(conn: Conn<EngineSide>, vfs: String) -> Fetch {
    Arc::new(move |object, offset, len| {
        if cellobjects::js::turn_is_cut() {
            return Err("the statement was ended with its turn".to_string());
        }
        let request = v1::PageRunRequest {
            vfs: vfs.clone(),
            runs: vec![v1::PageRun {
                first_page: 0,
                page_count: 0,
                object,
                offset,
                len,
            }],
        };
        let message = v1::FromEngine {
            msg: Some(FromMsg::PageRunRequest(request)),
            ..Default::default()
        };
        let reply = crate::capture::wait(conn.call(message))
            .map_err(|failure| format!("the node did not answer a page run request: {failure}"))?;
        let Some(ToMsg::PageRunReply(reply)) = reply.msg else {
            return Err("the node answered a page run request with another message".to_string());
        };
        if let Some(refusal) = reply.error {
            return Err(format!(
                "the node refused a page run request: {:?}: {}",
                refusal.kind(),
                refusal.message
            ));
        }
        let mut runs = reply.runs.into_iter();
        match (runs.next().and_then(|run| run.kind), runs.next()) {
            (Some(v1::page_run_data::Kind::Inline(bytes)), None) => Ok(bytes.into()),
            (Some(v1::page_run_data::Kind::Slab(_)), None) => {
                Err("the node answered a page run in a slab, which this engine has not".to_string())
            }
            _ => {
                Err("the node answered a page run request with another number of runs".to_string())
            }
        }
    })
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Fill {
    Idle,
    Queued,
    Running,
    Ended,
}

pub struct Registration {
    vfs: String,
    path: PathBuf,
    page_size: u32,
    bytes_per_second: u64,
    capture: Mutex<Option<String>>,
    fill: Mutex<Fill>,
    fill_changed: Condvar,
    stop: AtomicBool,
}

type Filled = Arc<dyn Fn(&str) + Send + Sync>;

type FillJob = (Arc<Registration>, Filled);

#[derive(Default)]
pub struct Registry {
    registered: Mutex<HashMap<String, Arc<Registration>>>,
    fills: Mutex<Option<mpsc::Sender<FillJob>>>,
}

impl Registry {
    pub fn register(&self, request: &v1::RegisterPaged, fetch: Fetch) -> Result<(), v1::Error> {
        let invalid = |text: &str| error(v1::ErrorKind::InvalidArgument, text);
        if request.vfs.is_empty() {
            return Err(invalid("a paged VFS needs a name"));
        }
        let mut registered = lock(&self.registered);
        if registered.contains_key(&request.vfs) {
            return Err(invalid(&format!(
                "the VFS {} is registered already",
                request.vfs
            )));
        }
        let reader = RunReader::new(
            request.page_size,
            request.commit,
            request.objects.len(),
            &request.page_map,
            fetch,
        )
        .map_err(|text| invalid(&text))?;
        let path = PathBuf::from(&request.path);
        paged_vfs::register_paged_vfs(&request.vfs, None, &path, Arc::new(reader)).map_err(
            |failure| {
                error(
                    v1::ErrorKind::Sqlite,
                    &format!("register the VFS {}: {failure}", request.vfs),
                )
            },
        )?;
        registered.insert(
            request.vfs.clone(),
            Arc::new(Registration {
                vfs: request.vfs.clone(),
                path,
                page_size: request.page_size,
                bytes_per_second: request.hydrate_bytes_per_second,
                capture: Mutex::new(None),
                fill: Mutex::new(Fill::Idle),
                fill_changed: Condvar::new(),
                stop: AtomicBool::new(false),
            }),
        );
        Ok(())
    }

    pub fn unregister(&self, vfs: &str) -> Result<(), v1::Error> {
        let mut registered = lock(&self.registered);
        let Some(registration) = registered.get(vfs) else {
            return Ok(());
        };
        if let Some(cell) = lock(&registration.capture).as_ref() {
            return Err(error(
                v1::ErrorKind::InvalidArgument,
                &format!("the capture of {cell} is open through the VFS {vfs}: close it instead"),
            ));
        }
        registered.remove(vfs);
        drop(registered);
        unregister(vfs);
        Ok(())
    }

    pub fn attach(&self, vfs: &str, cell: &str, path: &Path) -> Result<Arc<Registration>, String> {
        let registered = lock(&self.registered);
        let Some(registration) = registered.get(vfs) else {
            return Err(format!("no VFS {vfs} is registered"));
        };
        if registration.path != path {
            return Err(format!(
                "the VFS {vfs} serves {}, not {}",
                registration.path.display(),
                path.display()
            ));
        }
        let mut capture = lock(&registration.capture);
        if let Some(other) = capture.as_ref() {
            return Err(format!(
                "the capture of {other} is open through the VFS {vfs}"
            ));
        }
        *capture = Some(cell.to_string());
        Ok(registration.clone())
    }

    pub fn detach(&self, registration: &Registration) {
        *lock(&registration.capture) = None;
    }

    pub fn start_fill(&self, registration: &Arc<Registration>, filled: Filled) {
        if registration.bytes_per_second == 0 {
            return;
        }
        *lock(&registration.fill) = Fill::Queued;
        let mut fills = lock(&self.fills);
        let job = (registration.clone(), filled);
        let job = match fills.as_ref() {
            Some(inbox) => match inbox.send(job) {
                Ok(()) => return,
                Err(mpsc::SendError(job)) => job,
            },
            None => job,
        };
        let (inbox, jobs) = mpsc::channel::<FillJob>();
        let started = std::thread::Builder::new()
            .name("paged-fill".to_string())
            .spawn(move || {
                for (registration, filled) in jobs {
                    registration.fill(&*filled);
                }
            });
        match started {
            Ok(_) => {
                let _ = inbox.send(job);
                *fills = Some(inbox);
            }
            Err(failure) => {
                tracing::warn!(event = "paged_fill_not_started", %failure);
                job.0.set_fill(Fill::Ended);
            }
        }
    }

    pub fn end(&self, registration: &Arc<Registration>) {
        registration.stop.store(true, Ordering::SeqCst);
        {
            let mut fill = lock(&registration.fill);
            while *fill == Fill::Running {
                fill = registration
                    .fill_changed
                    .wait(fill)
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
            }
        }
        lock(&self.registered).remove(&registration.vfs);
        unregister(&registration.vfs);
    }

    pub fn complete(&self, registration: &Registration) -> bool {
        paged_vfs::hydration(&registration.vfs).is_some_and(|hydration| hydration.complete())
    }
}

fn unregister(vfs: &str) {
    if let Err(failure) = paged_vfs::unregister_paged_vfs(vfs) {
        tracing::warn!(event = "paged_vfs_not_unregistered", vfs, %failure);
    }
}

impl Registration {
    fn set_fill(&self, fill: Fill) {
        *lock(&self.fill) = fill;
        self.fill_changed.notify_all();
    }

    fn fill(&self, filled: &(dyn Fn(&str) + Send + Sync)) {
        {
            let mut fill = lock(&self.fill);
            if self.stop.load(Ordering::SeqCst) {
                *fill = Fill::Ended;
                return;
            }
            *fill = Fill::Running;
        }
        let complete = self.fill_steps();
        self.set_fill(Fill::Ended);
        if complete {
            filled(&self.vfs);
        }
    }

    fn fill_steps(&self) -> bool {
        let step_bytes = u64::from(FILL_STEP_PAGES) * u64::from(self.page_size);
        let step = Duration::from_millis((step_bytes * 1000 / self.bytes_per_second).max(1));
        let mut hydrator = match paged_vfs::Hydrator::open(&self.vfs, &self.path) {
            Ok(hydrator) => hydrator,
            Err(failure) => {
                tracing::warn!(event = "paged_fill_not_opened", vfs = self.vfs, %failure);
                return false;
            }
        };
        let mut steps = 0u64;
        loop {
            if self.stop.load(Ordering::SeqCst) {
                return false;
            }
            match hydrator.step(FILL_STEP_PAGES) {
                Ok(progress) if progress.complete() => {
                    tracing::info!(
                        event = "paged_hydrated",
                        vfs = self.vfs,
                        pages = progress.total,
                        faults = progress.faults,
                        steps,
                        "a paged cell holds its whole cut"
                    );
                    return true;
                }
                Ok(_) => steps += 1,
                Err(failure) => {
                    tracing::warn!(event = "paged_fill_stopped", vfs = self.vfs, %failure);
                    return false;
                }
            }
            let mut left = step;
            while !left.is_zero() && !self.stop.load(Ordering::SeqCst) {
                let nap = left.min(FILL_NAP);
                std::thread::sleep(nap);
                left -= nap;
            }
        }
    }
}

