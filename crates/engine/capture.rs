use std::collections::HashMap;
use std::collections::VecDeque;
use std::future::Future;
use std::path::Component;
use std::path::Path;
use std::path::PathBuf;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::MutexGuard;
use std::sync::OnceLock;
use std::task::Context;
use std::task::Poll;

use cellobjects_engine_wire::conn::bounded_error as error;
use cellobjects_engine_wire::conn::Conn;
use cellobjects_engine_wire::conn::EngineSide;
use cellobjects_engine_wire::conn::Owner;
use cellobjects_engine_wire::conn::Responder;
use cellobjects_engine_wire::v1;
use cellobjects_engine_wire::v1::from_engine::Msg as FromMsg;
use cellobjects_engine_wire::v1::to_engine::Msg as ToMsg;
use cellobjects_ltx::CheckpointMode;
use cellobjects_ltx::Db;
use cellobjects_ltx::Pos;
use cellobjects_ltx::TXID;

use crate::paged;

const KILL_AT_VARIABLE: &str = "CELLOBJECTS_ENGINE_TEST_KILL_AT";

static CAPTURES: OnceLock<Arc<Captures>> = OnceLock::new();

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

pub(crate) fn wait<F: Future>(future: F) -> F::Output {
    struct Unpark(std::thread::Thread);
    impl std::task::Wake for Unpark {
        fn wake(self: Arc<Self>) {
            self.0.unpark();
        }
    }
    let waker = std::task::Waker::from(Arc::new(Unpark(std::thread::current())));
    let mut context = Context::from_waker(&waker);
    let mut future = std::pin::pin!(tokio::task::unconstrained(future));
    loop {
        match future.as_mut().poll(&mut context) {
            Poll::Ready(output) => return output,
            Poll::Pending => std::thread::park(),
        }
    }
}

type Task = Box<dyn FnOnce() + Send>;
type Spawn = Box<dyn Fn(Task) + Send + Sync>;
type Job = Box<dyn FnOnce(&mut Option<Db>) + Send>;

struct Slot {
    queue: Mutex<Queue>,
    db: Mutex<Option<Db>>,
}

#[derive(Default)]
struct Queue {
    jobs: VecDeque<Job>,
    running: bool,
}

impl Slot {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            queue: Mutex::default(),
            db: Mutex::new(None),
        })
    }

    fn push(self: &Arc<Self>, spawn: &Spawn, job: Job) {
        let mut queue = lock(&self.queue);
        queue.jobs.push_back(job);
        if !queue.running {
            queue.running = true;
            drop(queue);
            let slot = self.clone();
            spawn(Box::new(move || slot.drain()));
        }
    }

    fn drain(&self) {
        loop {
            let job = {
                let mut queue = lock(&self.queue);
                match queue.jobs.pop_front() {
                    Some(job) => job,
                    None => {
                        queue.running = false;
                        return;
                    }
                }
            };
            let mut db = lock(&self.db);
            let ran = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| job(&mut db)));
            if ran.is_err() {
                tracing::error!(event = "capture_job_panicked");
            }
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Phase {
    Opening,
    Open,
    Closing,
}

struct Capture {
    slot: Arc<Slot>,
    phase: Phase,
    path: PathBuf,
    paged: Option<Arc<paged::Registration>>,
    vfs: Option<String>,
}

struct CellState {
    epoch: u64,
    capture: Option<Capture>,
    cell_open: bool,
}

pub struct Captures {
    data_dir: Option<PathBuf>,
    spawn: Spawn,
    cells: Mutex<HashMap<String, CellState>>,
    paged: paged::Registry,
    kill_at: Option<(String, u64)>,
    kill_hits: AtomicU64,
}

fn invalid(text: &str) -> v1::Error {
    error(v1::ErrorKind::InvalidArgument, text)
}

fn not_open(cell: &str, epoch: u64) -> v1::Error {
    error(
        v1::ErrorKind::NotFound,
        &format!("no capture is open for {cell} at epoch {epoch}"),
    )
}

fn failed(what: &str, failure: &cellobjects_ltx::Error) -> v1::Error {
    let kind = match failure {
        cellobjects_ltx::Error::Io(_) => v1::ErrorKind::Io,
        _ if cellobjects_ltx::internal::db::is_sqlite_busy_error(failure) => v1::ErrorKind::Sqlite,
        cellobjects_ltx::Error::Other(inner) if inner.is::<rusqlite::Error>() => {
            v1::ErrorKind::Sqlite
        }
        _ => v1::ErrorKind::Internal,
    };
    error(kind, &format!("{what}: {failure}"))
}

fn wire_pos(pos: Pos) -> v1::LtxPos {
    v1::LtxPos {
        txid: pos.txid.0,
        post_apply_checksum: pos.post_apply_checksum,
    }
}

fn inside(root: Option<&Path>, path: &str) -> Result<PathBuf, v1::Error> {
    let Some(root) = root else {
        return Err(invalid(
            "this engine was given no absolute data_dir, so it opens no file",
        ));
    };
    let path = PathBuf::from(path);
    let plain = path
        .components()
        .all(|part| matches!(part, Component::RootDir | Component::Normal(_)));
    if !plain || !path.starts_with(root) || path == root {
        return Err(invalid(&format!(
            "{} is not a file inside the engine's directory {}",
            path.display(),
            root.display()
        )));
    }
    Ok(path)
}

impl Captures {
    pub fn new(data_dir: &str, kill_at: Option<&str>, spawn: Spawn) -> Self {
        let data_dir = Some(PathBuf::from(data_dir)).filter(|dir| {
            dir.is_absolute()
                && dir
                    .components()
                    .all(|part| matches!(part, Component::RootDir | Component::Normal(_)))
        });
        let kill_at = kill_at.map(|point| match point.split_once(':') {
            Some((name, nth)) => (name.to_string(), nth.parse().unwrap_or(1)),
            None => (point.to_string(), 1),
        });
        Self {
            data_dir,
            spawn,
            cells: Mutex::default(),
            paged: paged::Registry::default(),
            kill_at,
            kill_hits: AtomicU64::new(0),
        }
    }

    fn kill_point(&self, name: &str) {
        let Some((point, nth)) = &self.kill_at else {
            return;
        };
        if point == name && self.kill_hits.fetch_add(1, Ordering::SeqCst) + 1 == *nth {
            unsafe { libc::kill(libc::getpid(), libc::SIGKILL) };
            loop {
                std::thread::park();
            }
        }
    }

    fn admit_open(
        &self,
        cell: &str,
        epoch: u64,
        open: &v1::OpenCapture,
    ) -> Result<Arc<Slot>, v1::Error> {
        if cell.is_empty() {
            return Err(invalid("OpenCapture names no cell"));
        }
        let path = inside(self.data_dir.as_deref(), &open.path)?;
        let mut cells = lock(&self.cells);
        if let Some(state) = cells.get(cell) {
            return Err(invalid(&format!(
                "{cell} is here already, at epoch {}{}{}: close it before its capture is opened",
                state.epoch,
                if state.capture.is_some() {
                    ", with a capture"
                } else {
                    ""
                },
                if state.cell_open { ", open" } else { "" },
            )));
        }
        let paged = match open.vfs.as_deref() {
            Some(vfs) => Some(
                self.paged
                    .attach(vfs, cell, &path)
                    .map_err(|text| invalid(&text))?,
            ),
            None => None,
        };
        let slot = Slot::new();
        cells.insert(
            cell.to_string(),
            CellState {
                epoch,
                capture: Some(Capture {
                    slot: slot.clone(),
                    phase: Phase::Opening,
                    path,
                    paged,
                    vfs: open.vfs.clone(),
                }),
                cell_open: false,
            },
        );
        Ok(slot)
    }

    fn admit(&self, cell: &str, epoch: u64) -> Result<Arc<Slot>, v1::Error> {
        let cells = lock(&self.cells);
        match cells.get(cell).filter(|state| state.epoch == epoch) {
            Some(CellState {
                capture: Some(capture),
                ..
            }) if capture.phase != Phase::Closing => Ok(capture.slot.clone()),
            _ => Err(not_open(cell, epoch)),
        }
    }

    fn admit_close(&self, cell: &str, epoch: u64) -> Result<Arc<Slot>, v1::Error> {
        let mut cells = lock(&self.cells);
        let Some(state) = cells.get_mut(cell).filter(|state| state.epoch == epoch) else {
            return Err(not_open(cell, epoch));
        };
        let open = state.cell_open;
        match &mut state.capture {
            Some(capture) if capture.phase != Phase::Closing => {
                if open {
                    return Err(invalid(&format!(
                        "{cell} is open at epoch {epoch}: release it before its capture is closed"
                    )));
                }
                capture.phase = Phase::Closing;
                Ok(capture.slot.clone())
            }
            _ => Err(not_open(cell, epoch)),
        }
    }

    pub fn cell_opening(
        &self,
        cell: &str,
        epoch: u64,
        unreplicated: bool,
        vfs: Option<&str>,
    ) -> Result<(), v1::Error> {
        let mut cells = lock(&self.cells);
        match cells.get_mut(cell) {
            None if unreplicated && vfs.is_none() => {
                cells.insert(
                    cell.to_string(),
                    CellState {
                        epoch,
                        capture: None,
                        cell_open: true,
                    },
                );
                Ok(())
            }
            None if unreplicated => Err(invalid(&format!(
                "{cell} is unreplicated and names a paged VFS, which only a capture can open"
            ))),
            None => Err(invalid(&format!(
                "no capture is open for {cell}: open one first, or set unreplicated"
            ))),
            Some(state) if state.cell_open => Err(invalid(&format!(
                "{cell} is open already, at epoch {}",
                state.epoch
            ))),
            Some(_) if unreplicated => Err(invalid(&format!(
                "{cell} has a capture, so it is not unreplicated"
            ))),
            Some(state) if state.epoch != epoch => Err(invalid(&format!(
                "the capture of {cell} is open at epoch {}, not {epoch}",
                state.epoch
            ))),
            Some(state) => {
                let capture = state.capture.as_ref().expect("a closed cell has a capture");
                if capture.phase != Phase::Open {
                    return Err(invalid(&format!(
                        "the capture of {cell} is {}, not open",
                        if capture.phase == Phase::Opening {
                            "still opening"
                        } else {
                            "closing"
                        }
                    )));
                }
                if capture.vfs.as_deref() != vfs {
                    return Err(invalid(&format!(
                        "the capture of {cell} is open through {:?}, the cell asks for {vfs:?}",
                        capture.vfs
                    )));
                }
                state.cell_open = true;
                Ok(())
            }
        }
    }

    pub fn cell_released(&self, cell: &str, epoch: u64) {
        let mut cells = lock(&self.cells);
        let Some(state) = cells.get_mut(cell).filter(|state| state.epoch == epoch) else {
            return;
        };
        state.cell_open = false;
        if state.capture.is_none() {
            cells.remove(cell);
        }
    }

    #[allow(dead_code)]
    pub fn has_capture(&self, cell: &str, epoch: u64) -> bool {
        lock(&self.cells)
            .get(cell)
            .is_some_and(|state| state.epoch == epoch && state.capture.is_some())
    }

    fn open(
        &self,
        cell: &str,
        epoch: u64,
        open: &v1::OpenCapture,
        db: &mut Option<Db>,
        filled: Arc<dyn Fn(&str) + Send + Sync>,
    ) -> v1::OpenCaptureReply {
        let (path, paged) = {
            let cells = lock(&self.cells);
            let capture = cells
                .get(cell)
                .and_then(|state| state.capture.as_ref())
                .expect("an admitted capture has its entry until it is closed");
            (capture.path.clone(), capture.paged.clone())
        };
        match self.open_db(cell, &path, open) {
            Ok((opened, reply)) => {
                *db = Some(opened);
                if let Some(capture) = lock(&self.cells)
                    .get_mut(cell)
                    .filter(|state| state.epoch == epoch)
                    .and_then(|state| state.capture.as_mut())
                {
                    if capture.phase == Phase::Opening {
                        capture.phase = Phase::Open;
                    }
                }
                if let Some(registration) = &paged {
                    self.paged.start_fill(registration, filled);
                }
                reply
            }
            Err(refusal) => {
                lock(&self.cells).remove(cell);
                if let Some(registration) = &paged {
                    self.paged.detach(registration);
                }
                v1::OpenCaptureReply {
                    error: Some(refusal),
                    ..Default::default()
                }
            }
        }
    }

    fn open_db(
        &self,
        cell: &str,
        path: &Path,
        open: &v1::OpenCapture,
    ) -> Result<(Db, v1::OpenCaptureReply), v1::Error> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).map_err(|failure| {
                error(
                    v1::ErrorKind::Io,
                    &format!("make the directory of {}: {failure}", path.display()),
                )
            })?;
        }
        let mut db = match open.vfs.as_deref() {
            Some(vfs) => Db::open_with_host_and_vfs(path, cellobjects_ltx::LtxHost::default(), vfs),
            None => Db::open(path),
        }
        .map_err(|failure| failed(&format!("open the capture of {}", path.display()), &failure))?;
        if let Some(pages) = open.truncate_threshold_pages {
            db.truncate_page_n = pages;
        }
        if open.vfs.is_some() {
            db.file_has_holes();
        }
        if let Some(continuation) = &open.continuation {
            if continuation.txid == 0 {
                return Err(invalid("a continuation at transaction zero"));
            }
            if continuation.source_epoch == 0 {
                return Err(invalid("a continuation that names no source epoch"));
            }
            db.seed_continuation(
                TXID(continuation.txid),
                continuation.commit,
                continuation.source_epoch,
            )
            .map_err(|failure| failed("write the continuation marker", &failure))?;
        }
        let (seed_pos, known) = match db.pos() {
            Ok(pos) if open.continuation.is_some() => (Pos::new(pos.txid, db.sum()), true),
            Ok(pos) => (pos, true),
            Err(failure) => {
                tracing::warn!(event = "capture_position_unknown", cell, %failure);
                (Pos::ZERO, false)
            }
        };
        let alarm = cellobjects::storage::persisted_alarm(
            &path.to_string_lossy(),
            cell,
            open.vfs.as_deref(),
        )
        .map_err(|failure| {
            error(v1::ErrorKind::Sqlite, &format!("{failure:#}"))
        })?;
        let reply = v1::OpenCaptureReply {
            error: None,
            seed_pos: Some(wire_pos(seed_pos)),
            persisted_alarm: Some(v1::AlarmSnapshot {
                at_ms: alarm.map(|(at_ms, ..)| at_ms),
                source: None,
            }),
            known,
        };
        Ok((db, reply))
    }

    fn capture(&self, db: &mut Option<Db>, seq: u64) -> v1::CaptureDone {
        let refuse = |error| v1::CaptureDone {
            error: Some(error),
            seq,
            ..Default::default()
        };
        let Some(db) = db else {
            return refuse(error(v1::ErrorKind::NotFound, "the capture is not open"));
        };
        let before = db.pos().ok();
        if let Err(failure) = db.sync() {
            return refuse(failed("capture", &failure));
        }
        self.kill_point("capture_after_sync");
        let after = match db.pos() {
            Ok(pos) => pos,
            Err(failure) => return refuse(failed("read the captured position", &failure)),
        };
        let first = before.map_or(after.txid.0, |pos| pos.txid.0 + 1);
        let (min_txid, max_txid) = if before.is_some_and(|pos| pos.txid == after.txid) {
            (0, 0)
        } else {
            (first, after.txid.0)
        };
        v1::CaptureDone {
            error: None,
            seq,
            pos: Some(wire_pos(after)),
            min_txid,
            max_txid,
        }
    }

    fn checkpoint(&self, db: &mut Option<Db>, mode: i32) -> v1::CheckpointReply {
        let refuse = |error| v1::CheckpointReply {
            error: Some(error),
            ..Default::default()
        };
        let Some(db) = db else {
            return refuse(error(v1::ErrorKind::NotFound, "the capture is not open"));
        };
        let mode = match v1::CheckpointMode::try_from(mode) {
            Ok(v1::CheckpointMode::Passive) => CheckpointMode::Passive,
            Ok(v1::CheckpointMode::Full) => CheckpointMode::Full,
            Ok(v1::CheckpointMode::Restart) => CheckpointMode::Restart,
            Ok(v1::CheckpointMode::Truncate) => CheckpointMode::Truncate,
            _ => return refuse(invalid(&format!("no checkpoint mode {mode}"))),
        };
        match db.checkpoint(mode) {
            Ok(()) => {
                self.kill_point("checkpoint_after");
                let counters = db.last_sync_timing();
                v1::CheckpointReply {
                    error: None,
                    busy: counters.checkpoint_busy != 0,
                    wal_frames: counters.checkpoint_wal_frames.min(u64::from(u32::MAX)) as u32,
                    checkpointed_frames: counters.checkpoint_backfilled.min(u64::from(u32::MAX))
                        as u32,
                }
            }
            Err(failure) if cellobjects_ltx::internal::db::is_sqlite_busy_error(&failure) => {
                v1::CheckpointReply {
                    busy: true,
                    ..Default::default()
                }
            }
            Err(failure) => refuse(failed("checkpoint", &failure)),
        }
    }

    fn compare(&self, db: &mut Option<Db>) -> v1::CompareReply {
        let refuse = |error| v1::CompareReply {
            error: Some(error),
            ..Default::default()
        };
        let Some(db) = db else {
            return refuse(error(v1::ErrorKind::NotFound, "the capture is not open"));
        };
        let pages = match db.compare() {
            Ok(pages) => pages,
            Err(failure) => {
                return refuse(failed("compare the database with its copy", &failure));
            }
        };
        match db.pos() {
            Ok(pos) => v1::CompareReply {
                error: None,
                pos: Some(wire_pos(pos)),
                pages: pages.min(u64::from(u32::MAX)) as u32,
                skipped: db.sum() == 0,
            },
            Err(failure) => refuse(failed("read the captured position", &failure)),
        }
    }

    fn close(&self, cell: &str, epoch: u64, db: &mut Option<Db>) -> v1::CloseCaptureReply {
        let capture = {
            let mut cells = lock(&self.cells);
            match cells.get(cell) {
                Some(state) if state.epoch == epoch && !state.cell_open => {
                    cells.remove(cell).and_then(|state| state.capture)
                }
                _ => None,
            }
        };
        let mut reply = v1::CloseCaptureReply::default();
        match db.take() {
            Some(mut open) => {
                match open.pos() {
                    Ok(pos) => {
                        reply.pos = Some(wire_pos(pos));
                        reply.known = true;
                    }
                    Err(failure) => {
                        tracing::warn!(event = "capture_position_unknown", cell, %failure);
                    }
                }
                if let Err(failure) = open.close() {
                    reply.error = Some(failed("close the capture", &failure));
                }
            }
            None => reply.error = Some(not_open(cell, epoch)),
        }
        if let Some(registration) = capture.and_then(|capture| capture.paged) {
            self.paged.end(&registration);
        }
        reply
    }
}

pub fn configure(init: &v1::Init, runtime: tokio::runtime::Handle) {
    let kill_at = std::env::var(KILL_AT_VARIABLE).ok();
    let spawn: Spawn = Box::new(move |task| {
        runtime.spawn_blocking(task);
    });
    let captures = Captures::new(&init.data_dir, kill_at.as_deref(), spawn);
    if captures.data_dir.is_none() {
        tracing::warn!(
            event = "capture_disabled",
            data_dir = init.data_dir,
            "Init named no absolute data_dir: every OpenCapture will be refused"
        );
    }
    let _ = CAPTURES.set(Arc::new(captures));
}

#[allow(dead_code)]
pub fn cell_opening(
    cell: &str,
    epoch: u64,
    unreplicated: bool,
    vfs: Option<&str>,
) -> Result<(), v1::Error> {
    match CAPTURES.get() {
        Some(captures) => captures.cell_opening(cell, epoch, unreplicated, vfs),
        None => Err(error(
            v1::ErrorKind::Internal,
            "the captures are not configured",
        )),
    }
}

#[allow(dead_code)]
pub fn cell_released(cell: &str, epoch: u64) {
    if let Some(captures) = CAPTURES.get() {
        captures.cell_released(cell, epoch);
    }
}

fn answer(responder: Responder<EngineSide>, msg: FromMsg) {
    crate::trace::capture_reply(&msg);
    let message = v1::FromEngine {
        msg: Some(msg),
        ..Default::default()
    };
    if let Err(failure) = wait(responder.reply(message)) {
        tracing::warn!(event = "reply_not_sent", %failure);
    }
}

struct Command {
    left: AtomicUsize,
    responder: Mutex<Option<Responder<EngineSide>>>,
}

impl Command {
    fn report(&self, conn: &Conn<EngineSide>, item: &v1::CaptureItem, done: v1::CaptureDone) {
        crate::trace::capture_done(item, &done);
        let event = v1::FromEngine {
            cell: item.cell.clone(),
            epoch: item.epoch,
            msg: Some(FromMsg::CaptureDone(done)),
            ..Default::default()
        };
        let _ = wait(conn.send(event));
        if self.left.fetch_sub(1, Ordering::SeqCst) == 1 {
            self.finish();
        }
    }

    fn finish(&self) {
        if let Some(responder) = lock(&self.responder).take() {
            answer(
                responder,
                FromMsg::CaptureReply(v1::CaptureReply::default()),
            );
        }
    }
}

pub fn dispatch(
    conn: &Conn<EngineSide>,
    owner: &Owner,
    msg: ToMsg,
    responder: Responder<EngineSide>,
) -> Option<(ToMsg, Responder<EngineSide>)> {
    crate::trace::capture_command(owner, &msg);
    let Some(captures) = CAPTURES.get() else {
        return Some((msg, responder));
    };
    let captures = captures.clone();
    let (cell, epoch) = (owner.cell.clone(), owner.epoch);
    let later = |responder, msg: FromMsg| {
        (captures.spawn)(Box::new(move || answer(responder, msg)));
    };
    match msg {
        ToMsg::OpenCapture(open) => match captures.admit_open(&cell, epoch, &open) {
            Ok(slot) => {
                let conn = conn.clone();
                let on = captures.clone();
                slot.push(
                    &captures.spawn,
                    Box::new(move |db| {
                        let filled: Arc<dyn Fn(&str) + Send + Sync> = Arc::new(move |vfs| {
                            let filled = v1::PagedFilled {
                                vfs: vfs.to_string(),
                            };
                            let event = v1::FromEngine {
                                msg: Some(FromMsg::PagedFilled(filled)),
                                ..Default::default()
                            };
                            let _ = wait(conn.send(event));
                        });
                        let reply = on.open(&cell, epoch, &open, db, filled);
                        answer(responder, FromMsg::OpenCaptureReply(reply));
                    }),
                );
            }
            Err(error) => later(
                responder,
                FromMsg::OpenCaptureReply(v1::OpenCaptureReply {
                    error: Some(error),
                    ..Default::default()
                }),
            ),
        },
        ToMsg::Capture(capture) => {
            let command = Arc::new(Command {
                left: AtomicUsize::new(capture.items.len()),
                responder: Mutex::new(Some(responder)),
            });
            if capture.items.is_empty() {
                (captures.spawn)(Box::new(move || command.finish()));
                return None;
            }
            for item in capture.items {
                let (conn, command, on) = (conn.clone(), command.clone(), captures.clone());
                let queued = cellobjects::pool::trace_turn_scope(&item.cell)
                    .then(std::time::Instant::now);
                match captures.admit(&item.cell, item.epoch) {
                    Ok(slot) => slot.push(
                        &captures.spawn,
                        Box::new(move |db| {
                            let started = queued.map(|_| std::time::Instant::now());
                            let done = on.capture(db, item.seq);
                            if let (Some(queued), Some(started), Some(db), None) =
                                (queued, started, db.as_ref(), &done.error)
                            {
                                crate::trace::capture_timing(&item, queued, started, db.last_sync_timing());
                            }
                            command.report(&conn, &item, done);
                        }),
                    ),
                    Err(error) => (captures.spawn)(Box::new(move || {
                        let done = v1::CaptureDone {
                            error: Some(error),
                            seq: item.seq,
                            ..Default::default()
                        };
                        command.report(&conn, &item, done);
                    })),
                }
            }
        }
        ToMsg::Checkpoint(checkpoint) => match captures.admit(&cell, epoch) {
            Ok(slot) => {
                let on = captures.clone();
                slot.push(
                    &captures.spawn,
                    Box::new(move |db| {
                        let reply = on.checkpoint(db, checkpoint.mode);
                        answer(responder, FromMsg::CheckpointReply(reply));
                    }),
                );
            }
            Err(error) => later(
                responder,
                FromMsg::CheckpointReply(v1::CheckpointReply {
                    error: Some(error),
                    ..Default::default()
                }),
            ),
        },
        ToMsg::Compare(_) => match captures.admit(&cell, epoch) {
            Ok(slot) => {
                let on = captures.clone();
                slot.push(
                    &captures.spawn,
                    Box::new(move |db| {
                        answer(responder, FromMsg::CompareReply(on.compare(db)));
                    }),
                );
            }
            Err(error) => later(
                responder,
                FromMsg::CompareReply(v1::CompareReply {
                    error: Some(error),
                    ..Default::default()
                }),
            ),
        },
        ToMsg::CloseCapture(_) => match captures.admit_close(&cell, epoch) {
            Ok(slot) => {
                let on = captures.clone();
                slot.push(
                    &captures.spawn,
                    Box::new(move |db| {
                        let reply = on.close(&cell, epoch, db);
                        answer(responder, FromMsg::CloseCaptureReply(reply));
                    }),
                );
            }
            Err(error) => later(
                responder,
                FromMsg::CloseCaptureReply(v1::CloseCaptureReply {
                    error: Some(error),
                    ..Default::default()
                }),
            ),
        },
        ToMsg::RegisterPaged(register) => {
            let registered = inside(captures.data_dir.as_deref(), &register.path).and_then(|_| {
                let fetch = paged::fetch_through_node(conn.clone(), register.vfs.clone());
                captures.paged.register(&register, fetch)
            });
            later(
                responder,
                FromMsg::RegisterPagedReply(v1::RegisterPagedReply {
                    error: registered.err(),
                }),
            );
        }
        ToMsg::UnregisterPaged(unregister) => {
            let error = captures.paged.unregister(&unregister.vfs).err();
            later(
                responder,
                FromMsg::UnregisterPagedReply(v1::UnregisterPagedReply { error }),
            );
        }
        other => return Some((other, responder)),
    }
    None
}

impl Captures {
    fn holes(&self, cell: &str) -> bool {
        let registration = lock(&self.cells)
            .get(cell)
            .and_then(|state| state.capture.as_ref())
            .and_then(|capture| capture.paged.clone());
        registration.is_some_and(|registration| !self.paged.complete(&registration))
    }
}

