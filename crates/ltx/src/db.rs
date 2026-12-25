// Lines that end in "SHIELD" are new or changed by Reactive Technologies LLC,
// Copyright 2026. What is new in them is under the PolyForm Shield License 1.0.0
// only: see LICENSE at the top of the repository. The other lines stay under the
// licenses that NOTICE and THIRD-PARTY-NOTICES.txt name.

use crate::error::{new_ltx_error, Error, Result};
use crate::ltx::{self, lock_pgno, Crc64};
use crate::sums::Sums; // SHIELD
use crate::wal::{WalError, WalReader};
use crate::{
    ltx_file_path, ltx_level_dir, Checksum, Pos, CHECKPOINT_MODE_PASSIVE, CHECKPOINT_MODE_RESTART, // SHIELD
    CHECKPOINT_MODE_TRUNCATE, META_DIR_SUFFIX, TXID, WAL_FRAME_HEADER_SIZE, WAL_HEADER_SIZE,
};
use rusqlite::ffi;
use rusqlite::Connection;
use rusqlite::OpenFlags;
use std::borrow::Cow;
use std::collections::HashMap;
use std::ffi::c_int;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

fn sql_err(e: rusqlite::Error) -> Error {
    Error::Other(Box::new(e))
}

fn disable_lookaside(conn: &Connection) -> Result<()> {
    let result = unsafe {
        ffi::sqlite3_db_config(
            conn.handle(),
            ffi::SQLITE_DBCONFIG_LOOKASIDE,
            std::ptr::null_mut::<std::ffi::c_void>(),
            0,
            0,
        )
    };
    if result != ffi::SQLITE_OK {
        return Err(Error::Other(
            format!("disable SQLite lookaside failed: {result}").into(),
        ));
    }
    Ok(())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CheckpointMode {
    Passive,
    Full,
    Restart,
    Truncate,
}

#[derive(Clone, Copy, Debug)]
struct CheckpointPragma {
    busy: i64,
    wal_frames: i64,
    backfilled: i64,
}

impl std::fmt::Display for CheckpointMode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let s = match self {
            CheckpointMode::Passive => CHECKPOINT_MODE_PASSIVE,
            CheckpointMode::Full => crate::CHECKPOINT_MODE_FULL,
            CheckpointMode::Restart => CHECKPOINT_MODE_RESTART,
            CheckpointMode::Truncate => CHECKPOINT_MODE_TRUNCATE,
        };
        f.write_str(s)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Copied {
    Nothing,
    File,
    StartedOver, // SHIELD
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct LogIndex { // SHIELD
    salts: (u32, u32), // SHIELD
    frames: u32, // SHIELD
}

#[derive(Debug, Clone, Default)]
struct SyncInfo {
    offset: i64,
    salt1: u32,
    salt2: u32,
    end: i64,
    prev_commit: u32,
    snapshotting: bool,
    reason: String,
}

const RELATIVE_TRUNCATE_PAGES: u32 = 1024;

const WAL_STARTED_OVER: &str = "the log started over while its read lock was free"; // SHIELD
const COMPARED: &str = "the database is compared with its copy"; // SHIELD
const SUMS_UNKNOWN: &str = "the database file and the log do not give the last copy"; // SHIELD
const WAL_REPLACED: &str = "the log is not the successor of the one last copied"; // SHIELD

fn snapshot_reason_code(reason: &str) -> u8 {
    match reason {
        "" => 1,
        WAL_REPLACED => 3, // SHIELD
        "last page does not exist in last ltx file, wal overwritten by another process" => 4,
        WAL_STARTED_OVER => 6, // SHIELD
        COMPARED => 8, // SHIELD
        SUMS_UNKNOWN => 9, // SHIELD
        _ => 7,
    }
}

#[derive(Clone, Debug)]
struct LastL0Header {
    wal_offset: i64,
    wal_size: i64,
    wal_salt1: u32,
    wal_salt2: u32,
    commit: u32,
    final_pgno: u32,
    final_page: Vec<u8>,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct SyncTiming {
    pub prepare_us: u64,
    pub schema_check_us: u64,
    pub wal_exists_us: u64,
    pub initial_sync_us: u64, // SHIELD
    pub initial_fsync_us: u64, // SHIELD
    pub final_position_us: u64, // SHIELD
    pub checkpoint_trigger: &'static str, // SHIELD
    pub checkpoint_pre_sync_us: u64, // SHIELD
    pub checkpoint_barrier_us: u64, // SHIELD
    pub checkpoint_sequence_write_us: u64, // SHIELD
    pub checkpoint_restart_lock_us: u64, // SHIELD
    pub checkpoint_restart_sync_us: u64, // SHIELD
    pub passive_restore_us: u64, // SHIELD
    pub verify_us: u64,
    pub encode_write_us: u64,
    pub pos_us: u64,
    pub wal_read_us: u64,
    pub map_collect_us: u64,
    pub ltx_encode_us: u64,
    pub file_write_us: u64,
    pub wal_len_bytes: u64,
    pub pages: u64, // SHIELD
    pub snapshot: bool,
    pub wal_read_kind: u8,
    pub wal_read_bytes: u64,
    pub wal_image_bytes: u64,
    pub snapshot_reason: u8,
    pub fsync_us: u64,
    pub checkpoint_us: u64,
    pub passive_lock_us: u64, // SHIELD
    pub passive_seal_us: u64, // SHIELD
    pub passive_pragma_us: u64, // SHIELD
    pub checkpoint_runs: u64,
    pub checkpoint_wal_frames: u64,
    pub checkpoint_backfilled: u64,
    pub checkpoint_busy: u64,
    pub checkpoint_busy_errors: u64,
    pub checkpoint_restarts: u64,
}

pub struct Db {
    host: crate::LtxHost,
    path: PathBuf,
    meta_path: PathBuf,
    conn: Connection,
    rtx_conn: Connection,
    page_size: u32,

    read_lock_held: bool,

    last_sync_timing: SyncTiming,

    pub min_checkpoint_page_n: u32,
    pub truncate_page_n: u32,
    pub checkpoint_interval: Duration,
    pub busy_timeout: Duration,

    synced_since_checkpoint: bool,
    unsealed: bool, // SHIELD
    last_synced_wal_offset: i64,
    last_db_pages: u32,
    checkpointed_wal_offset: i64,
    verified_schema_version: Option<i64>,
    last_l0_header: Option<(TXID, LastL0Header)>,

    pos_cache: Option<Pos>,
    l0_dir_ready: bool,
    wal_file: Option<crate::HostFile>,
    max_l0_file_info: Option<ltx::FileInfo>,
    sums: Option<Sums>, // SHIELD
    tracks_sums: bool, // SHIELD
}

const CONTROL_TABLES_DDL: &str =
    "CREATE TABLE IF NOT EXISTS _litestream_seq (id INTEGER PRIMARY KEY, seq INTEGER);\
     CREATE TABLE IF NOT EXISTS _litestream_lock (id INTEGER);";

pub fn is_control_table(name: &str) -> bool {
    name.eq_ignore_ascii_case("_litestream_seq") || name.eq_ignore_ascii_case("_litestream_lock")
}

impl Db {
    pub const DEFAULT_MIN_CHECKPOINT_PAGE_N: u32 = 1000;
    pub const DEFAULT_TRUNCATE_PAGE_N: u32 = 121_359;

    pub const DEFAULT_CHECKPOINT_INTERVAL: Duration = Duration::from_secs(60);
    pub const DEFAULT_BUSY_TIMEOUT: Duration = Duration::from_secs(1);
    const LOCK_PROBE: Duration = Duration::from_millis(20); // SHIELD

    pub fn open(path: impl AsRef<Path>) -> Result<Db> {
        Self::open_with_host(path, crate::LtxHost::default())
    }

    pub fn open_with_host(path: impl AsRef<Path>, host: crate::LtxHost) -> Result<Db> {
        Self::open_with_host_and_optional_vfs(path, host, None)
    }

    pub fn open_with_host_and_vfs(
        path: impl AsRef<Path>,
        host: crate::LtxHost,
        vfs: &str,
    ) -> Result<Db> {
        Self::open_with_host_and_optional_vfs(path, host, Some(vfs))
    }

    fn open_with_host_and_optional_vfs(
        path: impl AsRef<Path>,
        host: crate::LtxHost,
        vfs: Option<&str>,
    ) -> Result<Db> {
        let path = path.as_ref().to_path_buf();
        let meta_path = Self::meta_path_for(&path);

        let open = |path: &Path| match vfs {
            Some(vfs) => Connection::open_with_flags_and_vfs(path, OpenFlags::default(), vfs),
            None => Connection::open(path),
        };
        let conn = open(&path).map_err(sql_err)?;
        disable_lookaside(&conn)?;
        conn.pragma_update(None, "cache_size", -64)
            .map_err(sql_err)?;

        conn.busy_timeout(Self::DEFAULT_BUSY_TIMEOUT)
            .map_err(sql_err)?;
        conn.pragma_update(None, "wal_autocheckpoint", 0)
            .map_err(sql_err)?;

        let mode: String = conn
            .query_row("PRAGMA journal_mode=WAL", [], |r| r.get(0))
            .map_err(sql_err)?;
        if mode != "wal" {
            return Err(Error::Other(
                format!("enable wal failed, mode={mode:?}").into(),
            ));
        }

        let rtx_conn = open(&path).map_err(sql_err)?;
        disable_lookaside(&rtx_conn)?;
        rtx_conn
            .pragma_update(None, "cache_size", -16)
            .map_err(sql_err)?;
        rtx_conn
            .busy_timeout(Self::DEFAULT_BUSY_TIMEOUT)
            .map_err(sql_err)?;

        let mut db = Db {
            host,
            path,
            meta_path,
            conn,
            rtx_conn,
            page_size: 0,
            read_lock_held: false,
            last_sync_timing: SyncTiming::default(),
            min_checkpoint_page_n: Self::DEFAULT_MIN_CHECKPOINT_PAGE_N,
            truncate_page_n: Self::DEFAULT_TRUNCATE_PAGE_N,
            checkpoint_interval: Self::DEFAULT_CHECKPOINT_INTERVAL,
            busy_timeout: Self::DEFAULT_BUSY_TIMEOUT,
            synced_since_checkpoint: false,
            unsealed: true, // SHIELD
            last_synced_wal_offset: 0,
            last_db_pages: 0,
            checkpointed_wal_offset: 0,
            verified_schema_version: None,
            last_l0_header: None,
            pos_cache: None,
            l0_dir_ready: false,
            wal_file: None,
            max_l0_file_info: None,
            sums: None,
            tracks_sums: true, // SHIELD
        };

        db.recover_wal_header()?;
        db.conn.execute_batch(CONTROL_TABLES_DDL).map_err(sql_err)?;

        db.acquire_read_lock()?;

        let page_size: i64 = db
            .conn
            .query_row("PRAGMA page_size", [], |r| r.get(0))
            .map_err(sql_err)?;
        if page_size <= 0 {
            return Err(Error::Other(
                format!("invalid db page size: {page_size}").into(),
            ));
        }
        db.page_size = page_size as u32;

        db.host.create_dir_all(&db.meta_path)?;

        remove_tmp_files(&db.host, &db.meta_path)?;

        db.ensure_wal_exists()?;

        Ok(db)
    }

    pub fn meta_path_for_path(path: impl AsRef<Path>) -> PathBuf {
        Self::meta_path_for(path.as_ref())
    }

    fn meta_path_for(path: &Path) -> PathBuf {
        let dir = path.parent();
        let file = path.file_name().map(|s| s.to_owned()).unwrap_or_default();
        let mut name = std::ffi::OsString::from(".");
        name.push(&file);
        name.push(META_DIR_SUFFIX);
        match dir {
            Some(d) if !d.as_os_str().is_empty() => d.join(name),
            _ => PathBuf::from(name),
        }
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn meta_path(&self) -> &Path {
        &self.meta_path
    }

    pub fn wal_path(&self) -> PathBuf {
        let mut s = self.path.clone().into_os_string();
        s.push("-wal");
        PathBuf::from(s)
    }

    fn ltx_dir(&self) -> String {
        crate::ltx_dir(&self.meta_path.to_string_lossy())
    }

    fn ltx_level_dir(&self, level: u32) -> String {
        ltx_level_dir(&self.meta_path.to_string_lossy(), level)
    }

    pub fn ltx_path(&self, level: u32, min_txid: TXID, max_txid: TXID) -> String {
        ltx_file_path(&self.meta_path.to_string_lossy(), level, min_txid, max_txid)
    }

    pub fn read_ltx_file(&self, level: u32, min_txid: TXID, max_txid: TXID) -> Result<Vec<u8>> {
        let path = self.ltx_path(level, min_txid, max_txid);
        Ok(self.host.read(Path::new(&path))?)
    }

    pub fn page_size(&self) -> u32 {
        self.page_size
    }

    fn acquire_read_lock(&mut self) -> Result<()> {
        if self.read_lock_held {
            return Ok(());
        }
        self.rtx_conn
            .prepare_cached("BEGIN")
            .and_then(|mut statement| statement.execute([]))
            .map_err(sql_err)?;
        if let Err(e) = self
            .rtx_conn
            .query_row("SELECT COUNT(1) FROM _litestream_seq", [], |r| {
                r.get::<_, i64>(0)
            })
        {
            let _ = self.rtx_conn.execute_batch("ROLLBACK");
            return Err(sql_err(e));
        }
        self.read_lock_held = true;
        Ok(())
    }

    fn release_read_lock(&mut self) -> Result<()> {
        self.unsealed = true; // SHIELD
        if !self.read_lock_held {
            return Ok(());
        }
        self.read_lock_held = false;
        rollback(&self.rtx_conn)
    }

    fn prepare(&mut self) -> Result<()> { // SHIELD
        if !self.conn.is_autocommit() { // SHIELD
            rollback(&self.conn)?; // SHIELD
        } // SHIELD
        self.ensure_control_tables()?;
        if self.read_lock_held && !self.rtx_conn.is_autocommit() { // SHIELD
            return Ok(());
        }
        self.release_read_lock()?;
        rollback(&self.rtx_conn)?; // SHIELD
        self.acquire_read_lock() // SHIELD
    } // SHIELD

    fn take_write_lock(&self) -> Result<()> { // SHIELD
        self.conn
            .prepare_cached("BEGIN IMMEDIATE") // SHIELD
            .and_then(|mut statement| statement.execute([]))
            .map(|_| ())
            .map_err(sql_err)
    }

    fn ensure_control_tables(&mut self) -> Result<()> {
        let version: i64 = self
            .conn
            .prepare_cached("PRAGMA schema_version")
            .and_then(|mut statement| statement.query_row([], |row| row.get(0)))
            .map_err(sql_err)?;
        if self.verified_schema_version == Some(version) {
            return Ok(());
        }
        self.conn
            .execute_batch(CONTROL_TABLES_DDL)
            .map_err(sql_err)?;
        let verified: i64 = self
            .conn
            .prepare_cached("PRAGMA schema_version")
            .and_then(|mut statement| statement.query_row([], |row| row.get(0)))
            .map_err(sql_err)?;
        self.verified_schema_version = Some(verified);
        Ok(())
    }

    fn with_wal_file<T>(
        &mut self,
        op: impl Fn(&mut crate::HostFile) -> std::io::Result<T>,
    ) -> std::io::Result<T> {
        let mut attempt = 0;
        loop {
            if self.wal_file.is_none() {
                self.wal_file = Some(self.host.open(&self.wal_path())?);
            }
            let file = self.wal_file.as_mut().expect("opened above");
            match op(file) {
                Ok(value) => return Ok(value),
                Err(error) => {
                    self.wal_file = None;
                    let retry = attempt == 0
                        && matches!(
                            error.kind(),
                            std::io::ErrorKind::NotFound | std::io::ErrorKind::UnexpectedEof
                        );
                    if !retry {
                        return Err(error);
                    }
                    attempt += 1;
                }
            }
        }
    }

    fn wal_header_bytes(&mut self) -> Result<[u8; WAL_HEADER_SIZE]> {
        let bytes = self.with_wal_file(|file| file.read_exact_at(0, WAL_HEADER_SIZE))?;
        Ok(bytes
            .try_into()
            .expect("the exact read has the header size"))
    }

    fn log_index(&self) -> Result<LogIndex> { // SHIELD
        const WORDS: usize = 12; // SHIELD
        const REGION: c_int = 32_768; // SHIELD
        let file = self.main_file()?; // SHIELD
        let mut index: *mut std::ffi::c_void = std::ptr::null_mut(); // SHIELD
        let (rc, barrier) = unsafe { // SHIELD
            let methods = &*(*file).pMethods; // SHIELD
            match methods.xShmMap { // SHIELD
                Some(map) if methods.iVersion >= 2 => { // SHIELD
                    (map(file, 0, REGION, 0, &mut index), methods.xShmBarrier) // SHIELD
                } // SHIELD
                _ => (ffi::SQLITE_NOLFS, None), // SHIELD
            } // SHIELD
        };
        if rc != ffi::SQLITE_OK || index.is_null() { // SHIELD
            return Err(
                std::io::Error::other(format!("map the log's index: sqlite rc {rc}")).into(), // SHIELD
            ); // SHIELD
        } // SHIELD
        let copy = |nth: usize| -> [u32; WORDS] { // SHIELD
            std::array::from_fn(|word| unsafe { // SHIELD
                index.cast::<u32>().add(nth * WORDS + word).read_volatile() // SHIELD
            }) // SHIELD
        }; // SHIELD
        for _ in 0..1_000 { // SHIELD
            let first = copy(0); // SHIELD
            if let Some(barrier) = barrier { // SHIELD
                unsafe { barrier(file) }; // SHIELD
            } // SHIELD
            if first == copy(1) && first[3].to_ne_bytes()[0] != 0 { // SHIELD
                return Ok(LogIndex { // SHIELD
                    salts: (u32::from_be(first[8]), u32::from_be(first[9])), // SHIELD
                    frames: first[4], // SHIELD
                }); // SHIELD
            } // SHIELD
            std::thread::yield_now(); // SHIELD
        } // SHIELD
        Err(std::io::Error::other("the log's index is never at rest").into()) // SHIELD
    } // SHIELD

    fn sync_info(&self, index: LogIndex, offset: i64) -> SyncInfo { // SHIELD
        let frame_size = self.page_size as i64 + WAL_FRAME_HEADER_SIZE as i64;
        SyncInfo {
            offset,
            salt1: index.salts.0, // SHIELD
            salt2: index.salts.1, // SHIELD
            end: WAL_HEADER_SIZE as i64 + i64::from(index.frames) * frame_size, // SHIELD
            snapshotting: true,
            ..Default::default()
        }
    }

    fn wal_bytes_at(&mut self, offset: i64, n: i64) -> Result<Vec<u8>> {
        Ok(self.with_wal_file(|file| file.read_exact_at(offset as u64, n as usize))?)
    }

    fn recover_wal_header(&mut self) -> Result<()> {
        let header = match self.wal_header_bytes() {
            Ok(header) => header,
            Err(Error::Io(error))
                if matches!(
                    error.kind(),
                    std::io::ErrorKind::NotFound | std::io::ErrorKind::UnexpectedEof
                ) =>
            {
                return Ok(())
            }
            Err(error) => return Err(error),
        };
        match WalReader::new(&header) {
            Ok(_) => return Ok(()),
            Err(WalError::Eof) => {}
            Err(WalError::InvalidMagic(_)) => return Ok(()),
            Err(error) => return Err(error.into()),
        }

        let checkpoint = run_checkpoint_pragma(&self.conn, CheckpointMode::Truncate)?; // SHIELD
        if checkpoint.busy != 0 {
            return Err(sql_err(rusqlite::Error::SqliteFailure(
                ffi::Error::new(ffi::SQLITE_BUSY),
                Some("torn WAL recovery checkpoint is busy".to_string()),
            )));
        }
        Ok(())
    }

    fn ensure_wal_exists(&mut self) -> Result<()> {
        if self.wal_file_size()? >= WAL_HEADER_SIZE as i64 {
            return Ok(());
        }
        self.conn
            .execute_batch(
                "INSERT INTO _litestream_seq (id, seq) VALUES (1, 1) \
                 ON CONFLICT (id) DO UPDATE SET seq = seq + 1",
            )
            .map_err(sql_err)?;
        Ok(())
    }

    fn wal_file_size(&mut self) -> Result<i64> {
        match self.with_wal_file(|file| file.file_len()) {
            Ok(len) => Ok(len as i64),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(0),
            Err(e) => Err(e.into()),
        }
    }

    fn db_file_size(&self) -> Result<i64> {
        match self.host.metadata(&self.path) {
            Ok(md) => Ok(md.len as i64),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(0),
            Err(e) => Err(e.into()),
        }
    }

    fn max_ltx(&self) -> Result<(TXID, TXID)> {
        let dir = self.ltx_level_dir(0);
        let entries = match self.host.read_dir(Path::new(&dir)) {
            Ok(e) => e,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok((TXID(0), TXID(0))),
            Err(e) => return Err(e.into()),
        };
        let mut min_txid = TXID(0);
        let mut max_txid = TXID(0);
        for ent in entries {
            let name = ent.file_name;
            let name = name.to_string_lossy();
            if let Ok((mn, mx)) = ltx::parse_filename(&name) {
                if mx > max_txid {
                    min_txid = mn;
                    max_txid = mx;
                }
            }
        }
        Ok((min_txid, max_txid))
    }

    pub fn pos(&mut self) -> Result<Pos> {
        if let Some(p) = self.pos_cache {
            return Ok(p);
        }

        let (min_txid, max_txid) = self.max_ltx()?;
        if min_txid == TXID(0) {
            return Ok(Pos::ZERO);
        }

        let ltx_path = self.ltx_path(0, min_txid, max_txid);
        let bytes = match self.host.read(Path::new(&ltx_path)) {
            Ok(b) => b,
            Err(e) => {
                return Err(Error::Ltx(Box::new(new_ltx_error(
                    "open",
                    &ltx_path,
                    0,
                    min_txid.0,
                    max_txid.0,
                    e.into(),
                ))));
            }
        };

        let decoded = match ltx::decode_file(&bytes) {
            Ok(d) => d,
            Err(_e) => {
                return Err(Error::Ltx(Box::new(new_ltx_error(
                    "verify",
                    &ltx_path,
                    0,
                    min_txid.0,
                    max_txid.0,
                    Error::LTXCorrupted,
                ))));
            }
        };

        let pos = Pos::new(decoded.header.max_txid, decoded.trailer.post_apply_checksum);
        self.pos_cache = Some(pos);
        Ok(pos)
    }

    fn invalidate_pos_cache(&mut self) {
        self.pos_cache = None;
    }

    pub fn reset_local_state(&mut self) -> Result<()> {
        match self.host.remove_dir_all(Path::new(&self.ltx_dir())) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e.into()),
        }
        self.max_l0_file_info = None;
        self.sums = None; // SHIELD
        self.invalidate_pos_cache();
        self.unsealed = true; // SHIELD
        Ok(())
    }

    pub fn seed_l0_baseline(&mut self, min_txid: TXID, max_txid: TXID, data: &[u8]) -> Result<()> {
        self.unsealed = true; // SHIELD
        self.sums = None; // SHIELD
        let l0_dir = self.ltx_level_dir(0);
        match self.host.remove_dir_all(Path::new(&l0_dir)) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e.into()),
        }
        self.max_l0_file_info = None;
        self.invalidate_pos_cache();
        self.host.create_dir_all(Path::new(&l0_dir))?;

        let local_path = self.ltx_path(0, min_txid, max_txid);
        let tmp_path = format!("{local_path}.tmp");
        let _ = write_file_atomic(&self.host, &tmp_path, &local_path, data)?;
        self.last_l0_header = None;
        self.invalidate_pos_cache();
        Ok(())
    }

    pub fn seed_continuation(&mut self, txid: TXID, commit: u32, source: u64) -> Result<Vec<u8>> { // SHIELD
        let wal = self.wal_header_bytes()?;
        let sums = if self.tracks_sums { // SHIELD
            let size = self.db_file_size()?; // SHIELD
            if size != i64::from(commit) * i64::from(self.page_size) { // SHIELD
                return Err(Error::Other(
                    format!("the database has {size} bytes, and save {txid} had {commit} pages") // SHIELD
                        .into(), // SHIELD
                )); // SHIELD
            } // SHIELD
            Some(self.add_up(commit, |_| Ok(None))?) // SHIELD
        } else { // SHIELD
            None // SHIELD
        }; // SHIELD
        let sum = sums.as_ref().map_or(0, Sums::whole); // SHIELD
        let header = ltx::Header {
            version: ltx::VERSION,
            flags: if sums.is_some() && txid != TXID(1) { // SHIELD
                0 // SHIELD
            } else { // SHIELD
                ltx::HEADER_FLAG_NO_CHECKSUM // SHIELD
            }, // SHIELD
            page_size: self.page_size,
            commit,
            min_txid: txid,
            max_txid: txid,
            timestamp: self.host.now_unix_millis(),
            pre_apply_checksum: if txid == TXID(1) { 0 } else { sum }, // SHIELD
            wal_offset: WAL_HEADER_SIZE as i64,
            wal_size: 0,
            wal_salt1: be_u32(&wal[16..]),
            wal_salt2: be_u32(&wal[20..]),
            node_id: source, // SHIELD
        }; // SHIELD
        let post = if header.no_checksum() { 0 } else { sum }; // SHIELD
        let baseline = ltx::encode_file(&header, &[], post)?; // SHIELD
        self.seed_l0_baseline(txid, txid, &baseline)?;
        self.sums = sums; // SHIELD
        Ok(baseline)
    }

    pub fn file_has_holes(&mut self) { // SHIELD
        self.tracks_sums = false; // SHIELD
        self.sums = None; // SHIELD
        self.truncate_page_n = 0; // SHIELD
    } // SHIELD

    pub fn sum(&self) -> Checksum { // SHIELD
        self.sums.as_ref().map_or(0, Sums::whole) // SHIELD
    } // SHIELD

    fn add_up(&self, commit: u32, newer: impl Fn(u32) -> Result<Option<Vec<u8>>>) -> Result<Sums> { // SHIELD
        let lock = lock_pgno(self.page_size);
        let mut sums = Sums::new(); // SHIELD
        for pgno in (1..=commit).filter(|pgno| *pgno != lock) {
            match newer(pgno)? { // SHIELD
                Some(page) => sums.set(pgno, &page), // SHIELD
                None => sums.set(pgno, &self.read_db_page(pgno)?), // SHIELD
            } // SHIELD
        } // SHIELD
        Ok(sums) // SHIELD
    } // SHIELD

    fn learn_sums(&self, info: &SyncInfo, sum: Checksum) -> Result<Option<Sums>> { // SHIELD
        let wal = WalImage::whole(self.host.read(&self.wal_path())?, info.offset); // SHIELD
        let mut page_map = HashMap::new(); // SHIELD
        if info.offset > WAL_HEADER_SIZE as i64 { // SHIELD
            let Ok(mut reader) = WalReader::new(&wal.bytes) else { // SHIELD
                return Ok(None);
            };
            let (pages, end, _) = reader.page_map().map_err(Error::from)?; // SHIELD
            if end != info.offset { // SHIELD
                return Ok(None);
            }
            page_map = pages; // SHIELD
        } // SHIELD
        let in_file = (self.db_file_size()? / i64::from(self.page_size)) as u32; // SHIELD
        let lock = lock_pgno(self.page_size);
        if (in_file + 1..=info.prev_commit) // SHIELD
            .any(|pgno| pgno != lock && !page_map.contains_key(&pgno)) // SHIELD
        { // SHIELD
            return Ok(None);
        }
        let sums = self.add_up(info.prev_commit, |pgno| { // SHIELD
            page_map // SHIELD
                .get(&pgno) // SHIELD
                .map(|&offset| wal.page(offset, self.page_size).map(<[u8]>::to_vec)) // SHIELD
                .transpose()
        })?;
        Ok((sums.whole() == sum).then_some(sums)) // SHIELD
    } // SHIELD

    pub fn compare(&mut self) -> Result<u64> { // SHIELD
        for _ in 0..10 {
            self.sync()?; // SHIELD
            if self.sums.is_none() { // SHIELD
                return Ok(0);
            }
            let mut info = self.sync_info(self.log_index()?, WAL_HEADER_SIZE as i64); // SHIELD
            let copied = self.last_l0_header.as_ref().is_some_and(|(_, last)| { // SHIELD
                (last.wal_salt1, last.wal_salt2) == (info.salt1, info.salt2) // SHIELD
                    && last.wal_offset + last.wal_size == info.end // SHIELD
            }); // SHIELD
            if !copied { // SHIELD
                continue; // SHIELD
            } // SHIELD
            info.reason = COMPARED.to_string(); // SHIELD
            match self.sync_inner(info)? { // SHIELD
                Copied::Nothing => return Ok(0), // SHIELD
                Copied::File => return Ok(self.last_sync_timing.pages), // SHIELD
                Copied::StartedOver => {} // SHIELD
            } // SHIELD
        } // SHIELD
        Err(Error::Other( // SHIELD
            "the database was written to each time it was to be compared".into(), // SHIELD
        )) // SHIELD
    }

    pub fn last_sync_timing(&self) -> SyncTiming {
        self.last_sync_timing
    }

    pub fn sync(&mut self) -> Result<()> {
        self.sync_with_verify_hook(None)
    }

    fn sync_with_verify_hook(&mut self, hook: Option<Box<dyn FnOnce()>>) -> Result<()> {
        self.last_sync_timing = SyncTiming::default();
        let phase = crate::host::telemetry_us();
        self.prepare()?; // SHIELD
        step("sync: prepared")?; // SHIELD
        let schema_done = crate::host::telemetry_us();
        self.last_sync_timing.schema_check_us = schema_done.saturating_sub(phase);

        if self.wal_file_size()? < WAL_HEADER_SIZE as i64 && self.is_being_written()? { // SHIELD
            return self.sync_empty_log(); // SHIELD
        } // SHIELD
        if let Err(error) = self.ensure_wal_exists() { // SHIELD
            if !is_sqlite_busy_error(&error) { // SHIELD
                return Err(error);
            }
            if self.wal_file_size()? < WAL_HEADER_SIZE as i64 { // SHIELD
                return self.sync_empty_log(); // SHIELD
            } // SHIELD
        } // SHIELD
        step("sync: the log exists")?; // SHIELD
        self.last_sync_timing.wal_exists_us =
            crate::host::telemetry_us().saturating_sub(schema_done);
        self.last_sync_timing.prepare_us = crate::host::telemetry_us().saturating_sub(phase);

        let initial_start = crate::host::telemetry_us(); // SHIELD
        let (orig_wal_size, new_wal_size, synced) = self.verify_and_sync(hook)?;
        self.last_sync_timing.initial_sync_us = // SHIELD
            crate::host::telemetry_us().saturating_sub(initial_start); // SHIELD
        self.last_sync_timing.initial_fsync_us = self.last_sync_timing.fsync_us; // SHIELD

        step("sync: copied")?; // SHIELD

        if synced {
            self.synced_since_checkpoint = true;
        }

        let phase = crate::host::telemetry_us();
        self.checkpoint_if_needed(orig_wal_size, new_wal_size)?;
        self.last_sync_timing.checkpoint_us = crate::host::telemetry_us().saturating_sub(phase);

        let pos_start = crate::host::telemetry_us(); // SHIELD
        let _ = self.pos()?;
        self.last_sync_timing.final_position_us = // SHIELD
            crate::host::telemetry_us().saturating_sub(pos_start); // SHIELD

        Ok(()) // SHIELD
    } // SHIELD

    fn sync_empty_log(&mut self) -> Result<()> { // SHIELD
        if self.unsealed || self.pos()?.txid == TXID(0) { // SHIELD
            let mut info = self.sync_info(self.log_index()?, WAL_HEADER_SIZE as i64); // SHIELD
            info.reason = "log emptied while a transaction is open".to_string(); // SHIELD
            if self.sync_inner(info)? == Copied::StartedOver { // SHIELD
                self.verify_and_sync(None)?;
            }
        }
        Ok(())
    }

    fn verify_and_sync(&mut self, between: Option<Box<dyn FnOnce()>>) -> Result<(i64, i64, bool)> {
        let mut orig_wal_size = self.last_synced_wal_offset;
        if orig_wal_size == 0 {
            orig_wal_size = self.wal_file_size()?;
        }

        let mut between = between; // SHIELD
        let mut copied = Copied::StartedOver; // SHIELD
        let mut phase = 0; // SHIELD
        for _ in 0..2 { // SHIELD
            phase = crate::host::telemetry_us();
            let info = self.verify()?;
            self.last_sync_timing.verify_us = crate::host::telemetry_us().saturating_sub(phase);
            if let Some(between) = between.take() { // SHIELD
                between(); // SHIELD
            } // SHIELD
            step("copy: verified")?; // SHIELD
            phase = crate::host::telemetry_us();
            copied = self.sync_inner(info)?; // SHIELD
            if copied != Copied::StartedOver { // SHIELD
                break; // SHIELD
            } // SHIELD
        } // SHIELD
        if copied == Copied::StartedOver { // SHIELD
            return Err(Error::Other(
                "the log started over twice while it was copied".into(), // SHIELD
            )); // SHIELD
        } // SHIELD
        self.last_sync_timing.encode_write_us = crate::host::telemetry_us()
            .saturating_sub(phase)
            .saturating_sub(self.last_sync_timing.fsync_us);

        let new_wal_size = self.last_synced_wal_offset;
        Ok((orig_wal_size, new_wal_size, copied == Copied::File)) // SHIELD
    }

    fn verify(&mut self) -> Result<SyncInfo> {
        let info = self.verify_log()?; // SHIELD
        let sum = self.pos()?.post_apply_checksum; // SHIELD
        if info.snapshotting || self.sums.is_some() || !self.tracks_sums || sum == 0 { // SHIELD
            return Ok(info);
        }
        self.sums = self.learn_sums(&info, sum)?; // SHIELD
        if self.sums.is_some() { // SHIELD
            return Ok(info);
        }
        let mut whole = self.sync_info(self.log_index()?, WAL_HEADER_SIZE as i64); // SHIELD
        whole.reason = SUMS_UNKNOWN.to_string(); // SHIELD
        Ok(whole) // SHIELD
    } // SHIELD

    fn verify_log(&mut self) -> Result<SyncInfo> { // SHIELD
        let frame_size = self.page_size as i64 + WAL_FRAME_HEADER_SIZE as i64;
        let mut info = self.sync_info(self.log_index()?, WAL_HEADER_SIZE as i64); // SHIELD

        let pos = self.pos()?;
        if pos.txid == TXID(0) {
            return Ok(info);
        }
        let cache_hit = matches!(&self.last_l0_header, Some((txid, _)) if *txid == pos.txid);
        let (hdr, ltx_bytes) = if cache_hit {
            let (_, cached) = self.last_l0_header.as_ref().expect("matched above");
            (cached.clone(), None)
        } else {
            let ltx_path = self.ltx_path(0, pos.txid, pos.txid);
            let ltx_bytes = match self.host.read(Path::new(&ltx_path)) {
                Ok(b) => b,
                Err(e) => {
                    return Err(Error::Ltx(Box::new(new_ltx_error(
                        "open",
                        &ltx_path,
                        0,
                        pos.txid.0,
                        pos.txid.0,
                        e.into(),
                    ))));
                }
            };
            let parsed = match ltx::Header::parse(&ltx_bytes) {
                Ok(h) => h,
                Err(_) => {
                    return Err(Error::Ltx(Box::new(new_ltx_error(
                        "decode",
                        &ltx_path,
                        0,
                        pos.txid.0,
                        pos.txid.0,
                        Error::LTXCorrupted,
                    ))));
                }
            };
            (
                LastL0Header {
                    wal_offset: parsed.wal_offset,
                    wal_size: parsed.wal_size,
                    wal_salt1: parsed.wal_salt1,
                    wal_salt2: parsed.wal_salt2,
                    commit: parsed.commit,
                    final_pgno: 0,
                    final_page: Vec::new(),
                },
                Some(ltx_bytes),
            )
        };
        info.offset = hdr.wal_offset + hdr.wal_size;
        info.prev_commit = hdr.commit;

        let same_log = (info.salt1, info.salt2) == (hdr.wal_salt1, hdr.wal_salt2); // SHIELD
        if !same_log || info.offset > info.end { // SHIELD
            let successor = (hdr.wal_salt1, hdr.wal_salt2) == (0, 0) // SHIELD
                || info.salt1 == hdr.wal_salt1.wrapping_add(1); // SHIELD
            info.offset = WAL_HEADER_SIZE as i64;
            info.snapshotting = self.unsealed || !successor; // SHIELD
            if self.unsealed { // SHIELD
                info.reason = WAL_STARTED_OVER.to_string(); // SHIELD
            } else if !successor { // SHIELD
                info.reason = WAL_REPLACED.to_string(); // SHIELD
            } // SHIELD
            return Ok(info);
        }

        if info.offset == WAL_HEADER_SIZE as i64 {
            info.snapshotting = false;
            return Ok(info);
        }

        let prev_wal_offset = info.offset - frame_size;
        if prev_wal_offset == WAL_HEADER_SIZE as i64 {
            info.snapshotting = false;
            return Ok(info);
        } else if prev_wal_offset < WAL_HEADER_SIZE as i64 {
            return Err(Error::Other(
                format!("prev WAL offset is less than the header size: {prev_wal_offset}").into(),
            ));
        }

        let last_page_match = match &ltx_bytes {
            Some(bytes) => self.last_page_match(bytes, &hdr, prev_wal_offset, frame_size)?,
            None => self.last_page_match_cached(&hdr, prev_wal_offset, frame_size)?,
        };
        if !last_page_match {
            info.offset = WAL_HEADER_SIZE as i64;
            info.reason =
                "last page does not exist in last ltx file, wal overwritten by another process"
                    .to_string();
            return Ok(info);
        }

        info.snapshotting = false;
        Ok(info)
    }

    fn last_page_match(
        &mut self,
        ltx_bytes: &[u8],
        hdr: &LastL0Header,
        prev_wal_offset: i64,
        frame_size: i64,
    ) -> Result<bool> {
        if prev_wal_offset <= WAL_HEADER_SIZE as i64 {
            return Ok(false);
        }

        let frame = self.wal_bytes_at(prev_wal_offset, frame_size)?;
        let pgno = be_u32(&frame[0..]);
        let fsalt1 = be_u32(&frame[8..]);
        let fsalt2 = be_u32(&frame[12..]);
        let data = &frame[WAL_FRAME_HEADER_SIZE..];

        if fsalt1 != hdr.wal_salt1 || fsalt2 != hdr.wal_salt2 {
            return Ok(false);
        }

        let pages = ltx::decode_file_pages(ltx_bytes).map_err(|_| Error::LTXCorrupted)?;
        for (p, page_data) in &pages {
            if *p == pgno && page_data.as_slice() == data {
                return Ok(true);
            }
        }
        Ok(false)
    }

    fn last_page_match_cached(
        &mut self,
        hdr: &LastL0Header,
        prev_wal_offset: i64,
        frame_size: i64,
    ) -> Result<bool> {
        if prev_wal_offset <= WAL_HEADER_SIZE as i64 || hdr.final_page.is_empty() {
            return Ok(false);
        }
        let frame = self.wal_bytes_at(prev_wal_offset, frame_size)?;
        let pgno = be_u32(&frame[0..]);
        let fsalt1 = be_u32(&frame[8..]);
        let fsalt2 = be_u32(&frame[12..]);
        let data = &frame[WAL_FRAME_HEADER_SIZE..];
        Ok(fsalt1 == hdr.wal_salt1
            && fsalt2 == hdr.wal_salt2
            && pgno == hdr.final_pgno
            && data == hdr.final_page.as_slice())
    }

    fn read_valid_wal_image(&mut self, info: &SyncInfo, start: usize) -> Result<(WalImage, usize)> {
        let end = info.end as usize; // SHIELD
        Ok(self.with_wal_file(|file| {
            let file_len = (file.file_len()? as usize).min(end); // SHIELD
            if start < WAL_HEADER_SIZE || start >= end || file_len < end { // SHIELD
                return Err(std::io::Error::from(std::io::ErrorKind::UnexpectedEof));
            }
            let from = start - WAL_HEADER_SIZE; // SHIELD
            let mut bytes = file.read_exact_at(from as u64, end - from)?; // SHIELD
            if from > 0 { // SHIELD
                let header = file.read_exact_at(0, WAL_HEADER_SIZE)?; // SHIELD
                bytes[..WAL_HEADER_SIZE].copy_from_slice(&header); // SHIELD
            } // SHIELD
            let read_bytes = bytes.len(); // SHIELD
            let image = WalImage { // SHIELD
                bytes, // SHIELD
                tail_base: if from == 0 { 0 } else { start }, // SHIELD
                file_len, // SHIELD
            }; // SHIELD
            Ok((image, read_bytes)) // SHIELD
        })?)
    }

    fn sync_inner(&mut self, info: SyncInfo) -> Result<Copied> { // SHIELD
        let phase = crate::host::telemetry_us();
        debug_assert!(!info.snapshotting || info.offset == WAL_HEADER_SIZE as i64); // SHIELD
        if info.offset == WAL_HEADER_SIZE as i64 {
            self.checkpointed_wal_offset = WAL_HEADER_SIZE as i64;
        }
        if !info.snapshotting && info.offset == info.end { // SHIELD
            self.unsealed = !self.read_lock_held; // SHIELD
            return Ok(Copied::Nothing); // SHIELD
        }
        let pos = self.pos()?;
        let tx_id = TXID(pos.txid.0 + 1);
        let filename = self.ltx_path(0, tx_id, tx_id);

        let db_size = self.db_file_size()?;
        let mut commit = (db_size / self.page_size as i64) as u32;
        self.last_db_pages = commit;
        self.last_sync_timing.pos_us = crate::host::telemetry_us().saturating_sub(phase);
        let phase = crate::host::telemetry_us();

        let frame_size_bytes = self.page_size as i64 + WAL_FRAME_HEADER_SIZE as i64;
        let wal = if info.snapshotting {
            self.last_sync_timing.wal_read_kind = 1;
            let bytes = self.host.read(&self.wal_path())?;
            self.last_sync_timing.wal_read_bytes = bytes.len() as u64;
            self.last_sync_timing.wal_len_bytes = bytes.len() as u64;
            WalImage::whole(bytes, info.end) // SHIELD
        } else {
            let start = if info.offset <= WAL_HEADER_SIZE as i64 + frame_size_bytes {
                WAL_HEADER_SIZE
            } else {
                (info.offset - frame_size_bytes) as usize
            };
            match self.read_valid_wal_image(&info, start) {
                Ok((image, read_bytes)) => {
                    self.last_sync_timing.wal_read_kind =
                        if start == WAL_HEADER_SIZE { 2 } else { 0 };
                    self.last_sync_timing.wal_read_bytes = read_bytes as u64;
                    self.last_sync_timing.wal_len_bytes = image.file_len as u64;
                    image
                }
                Err(_) => {
                    self.last_sync_timing.wal_read_kind = 3;
                    let bytes = self.host.read(&self.wal_path())?;
                    self.last_sync_timing.wal_read_bytes = bytes.len() as u64;
                    self.last_sync_timing.wal_len_bytes = bytes.len() as u64;
                    WalImage::whole(bytes, info.end) // SHIELD
                }
            }
        };

        self.last_sync_timing.wal_read_us = crate::host::telemetry_us().saturating_sub(phase);
        self.last_sync_timing.wal_image_bytes = wal.bytes.len() as u64;
        self.last_sync_timing.snapshot = info.snapshotting;
        self.last_sync_timing.snapshot_reason = if info.snapshotting {
            snapshot_reason_code(&info.reason)
        } else {
            0
        };
        let phase = crate::host::telemetry_us();

        if info.offset != WAL_HEADER_SIZE as i64 // SHIELD
            && matches!(
                wal.reader_at(info.offset, info.salt1, info.salt2),
                Err(crate::wal::WalError::PrevFrameMismatch)
            )
        {
            return Ok(Copied::StartedOver); // SHIELD
        } // SHIELD
        step("copy: log read")?; // SHIELD
        let no_header = info.snapshotting && wal.bytes.len() < WAL_HEADER_SIZE; // SHIELD
        if no_header && info.end > WAL_HEADER_SIZE as i64 { // SHIELD
            return Ok(Copied::StartedOver); // SHIELD
        } // SHIELD
        let ((page_map, max_offset, wal_commit), salts) = if no_header { // SHIELD
            ((HashMap::new(), 0, 0), (0, 0)) // SHIELD
        } else { // SHIELD
            let mut rd = if info.offset == WAL_HEADER_SIZE as i64 {
                WalReader::new(&wal.bytes).map_err(Error::from)?
            } else {
                wal.reader_at(info.offset, info.salt1, info.salt2)
                    .map_err(Error::from)?
            };
            let read = rd.page_map().map_err(Error::from)?; // SHIELD
            let has_frames = info.end > WAL_HEADER_SIZE as i64; // SHIELD
            if has_frames && (read.1 != info.end || rd.salt() != (info.salt1, info.salt2)) { // SHIELD
                return Ok(Copied::StartedOver); // SHIELD
            } // SHIELD
            (read, (info.salt1, info.salt2)) // SHIELD
        }; // SHIELD
        let (rd_salt1, rd_salt2) = salts; // SHIELD
        if wal_commit > 0 {
            commit = wal_commit;
        }

        let sz = if max_offset > 0 {
            max_offset - info.offset
        } else {
            0
        };
        if sz < 0 {
            return Err(Error::Other(
                format!(
                    "wal size must be positive: sz={sz}, maxOffset={max_offset}, info.offset={}",
                    info.offset
                )
                .into(),
            ));
        }

        let lock = lock_pgno(self.page_size);
        let page = |pgno: u32| -> Result<Cow<'_, [u8]>> { // SHIELD
            match page_map.get(&pgno) {
                Some(&offset) => wal.page(offset, self.page_size).map(Cow::Borrowed), // SHIELD
                None => self.read_db_page(pgno).map(Cow::Owned), // SHIELD
            } // SHIELD
        }; // SHIELD
        let mut numbers: Vec<u32> = if info.snapshotting { // SHIELD
            (1..=commit).filter(|pgno| *pgno != lock).collect() // SHIELD
        } else { // SHIELD
            changed_pages(&page_map, info.prev_commit, commit, lock) // SHIELD
        }; // SHIELD
        let first = pos.txid == TXID(0); // SHIELD
        let none = Sums::new(); // SHIELD
        let (base, pre) = match &self.sums { // SHIELD
            Some(sums) if !first => (Some(sums), sums.whole()), // SHIELD
            _ if first && self.tracks_sums => (Some(&none), 0), // SHIELD
            _ if info.snapshotting && self.tracks_sums && pos.post_apply_checksum != 0 => { // SHIELD
                (Some(&none), pos.post_apply_checksum) // SHIELD
            } // SHIELD
            _ => (None, 0), // SHIELD
        }; // SHIELD
        let compares = info.snapshotting && !first && self.sums.is_some(); // SHIELD
        if let (true, Some(sums)) = (compares, base) { // SHIELD
            let mut differing = Vec::new(); // SHIELD
            for pgno in numbers { // SHIELD
                if sums.differs(pgno, &page(pgno)?) { // SHIELD
                    differing.push(pgno); // SHIELD
                } // SHIELD
            } // SHIELD
            numbers = differing; // SHIELD
            if numbers.is_empty() && sums.len() == commit { // SHIELD
                step("copy: pages read")?; // SHIELD
                if !self.log_is_still(&info)? { // SHIELD
                    return Ok(Copied::StartedOver); // SHIELD
                } // SHIELD
                step("copy: log unchanged")?; // SHIELD
                let last = // SHIELD
                    last_l0_header(&wal, &info, sz, salts, commit, max_offset, self.page_size); // SHIELD
                self.last_l0_header = Some((pos.txid, last)); // SHIELD
                self.last_synced_wal_offset = info.offset + sz; // SHIELD
                self.unsealed = !self.read_lock_held; // SHIELD
                return Ok(Copied::Nothing); // SHIELD
            }
        }
        let header = ltx::Header {
            version: ltx::VERSION,
            flags: if base.is_some() { // SHIELD
                0 // SHIELD
            } else { // SHIELD
                ltx::HEADER_FLAG_NO_CHECKSUM // SHIELD
            }, // SHIELD
            page_size: self.page_size,
            commit,
            min_txid: tx_id,
            max_txid: tx_id,
            timestamp: self.host.now_unix_millis(),
            pre_apply_checksum: pre, // SHIELD
            wal_offset: info.offset,
            wal_size: sz,
            wal_salt1: rd_salt1,
            wal_salt2: rd_salt2,
            node_id: 0,
        };

        let tmp_filename = format!("{filename}.tmp");
        let parent = Path::new(&tmp_filename).parent().map(Path::to_path_buf);
        if !self.l0_dir_ready {
            if let Some(parent) = &parent {
                self.host.create_dir_all(parent)?;
            }
        }
        let file = match self.host.create(Path::new(&tmp_filename)) { // SHIELD
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                if let Some(parent) = &parent {
                    self.host.create_dir_all(parent)?;
                }
                self.host.create(Path::new(&tmp_filename))? // SHIELD
            } // SHIELD
            other => other?,
        };
        let written = (|| -> Result<Option<Written>> { // SHIELD
            let mut changed: Vec<(u32, Checksum)> = Vec::new(); // SHIELD
            let mut encoder = crate::codec::Encoder::new_legacy(std::io::BufWriter::with_capacity( // SHIELD
                256 << 10, // SHIELD
                PackageFile { file, size: 0 }, // SHIELD
            )); // SHIELD
            encoder.encode_header(header)?; // SHIELD
            for &pgno in &numbers { // SHIELD
                let data = page(pgno)?; // SHIELD
                if base.is_some() { // SHIELD
                    changed.push((pgno, ltx::checksum_page(pgno, &data))); // SHIELD
                } // SHIELD
                encoder.encode_page(ltx::PageHeader { pgno, flags: 0 }, &data)?; // SHIELD
            } // SHIELD
            let post = base.map_or(0, |sums| sums.after(&changed, commit)); // SHIELD
            encoder.close(post)?; // SHIELD
            step("copy: pages read")?; // SHIELD
            if !self.log_is_still(&info)? { // SHIELD
                return Ok(None);
            }
            step("copy: log unchanged")?; // SHIELD
            let mut out = encoder // SHIELD
                .writer // SHIELD
                .into_inner()
                .map_err(|failure| Error::Io(failure.into_error()))?; // SHIELD
            let phase = crate::host::telemetry_us();
            out.file.sync_all()?; // SHIELD
            let fsync_us = crate::host::telemetry_us().saturating_sub(phase);
            let size = out.size; // SHIELD
            drop(out); // SHIELD
            self.host // SHIELD
                .rename(Path::new(&tmp_filename), Path::new(&filename))?; // SHIELD
            Ok(Some(Written { // SHIELD
                post, // SHIELD
                size, // SHIELD
                fsync_us, // SHIELD
                changed, // SHIELD
            })) // SHIELD
        })(); // SHIELD
        let written = match written { // SHIELD
            Ok(Some(written)) => written, // SHIELD
            other => { // SHIELD
                let _ = self.host.remove_file(Path::new(&tmp_filename)); // SHIELD
                return other.map(|_| Copied::StartedOver); // SHIELD
            } // SHIELD
        }; // SHIELD
        let goes_on = base.is_some() && !std::ptr::eq(base.unwrap_or(&none), &none); // SHIELD
        self.sums = base.is_some().then(|| { // SHIELD
            let mut sums = if goes_on { self.sums.take() } else { None }.unwrap_or_else(Sums::new); // SHIELD
            sums.take(&written.changed, commit); // SHIELD
            sums // SHIELD
        }); // SHIELD
        self.l0_dir_ready = true;
        self.last_sync_timing.fsync_us = written.fsync_us; // SHIELD
        self.last_sync_timing.pages = numbers.len() as u64; // SHIELD
        self.last_sync_timing.ltx_encode_us = crate::host::telemetry_us()
            .saturating_sub(phase)
            .saturating_sub(written.fsync_us); // SHIELD
        let last = last_l0_header(&wal, &info, sz, salts, commit, max_offset, self.page_size); // SHIELD
        self.last_l0_header = Some((tx_id, last)); // SHIELD

        self.max_l0_file_info = Some(ltx::FileInfo {
            level: 0,
            min_txid: tx_id,
            max_txid: tx_id,
            pre_apply_checksum: pre, // SHIELD
            post_apply_checksum: written.post, // SHIELD
            size: written.size as i64, // SHIELD
            created_at: Some(system_time_from_unix_millis(self.host.now_unix_millis())),
        });
        self.pos_cache = Some(Pos::new(tx_id, written.post)); // SHIELD

        self.last_synced_wal_offset = info.offset + sz; // SHIELD

        self.unsealed = !self.read_lock_held; // SHIELD
        step("copy: file written")?; // SHIELD

        Ok(Copied::File) // SHIELD
    } // SHIELD

    fn log_is_still(&self, info: &SyncInfo) -> Result<bool> { // SHIELD
        Ok(self.log_index()?.salts == (info.salt1, info.salt2)) // SHIELD
    }

    fn collect_snapshot_pages(
        &self,
        wal: &WalImage,
        page_map: &HashMap<u32, i64>,
        commit: u32,
    ) -> Result<Vec<(u32, Vec<u8>)>> {
        let lock = lock_pgno(self.page_size);
        let mut out = Vec::with_capacity(commit as usize);
        for pgno in (1..=commit).filter(|pgno| *pgno != lock) {
            let data = match page_map.get(&pgno) {
                Some(&offset) => wal.page(offset, self.page_size)?.to_vec(), // SHIELD
                None => self.read_db_page(pgno)?,
            };
            out.push((pgno, data));
        }
        Ok(out)
    }

    fn read_db_page(&self, pgno: u32) -> Result<Vec<u8>> {
        let file = self.main_file()?; // SHIELD
        let n = self.page_size as usize;
        let mut page = vec![0u8; n];
        let offset = i64::from(pgno - 1) * i64::from(self.page_size);
        let rc = unsafe {
            let read = (*(*file).pMethods).xRead.expect("xRead");
            read(file, page.as_mut_ptr().cast(), n as c_int, offset)
        };
        if rc != ffi::SQLITE_OK {
            return Err(std::io::Error::other(format!("read page {pgno}: sqlite rc {rc}")).into());
        }
        Ok(page)
    }

    fn main_file(&self) -> Result<*mut ffi::sqlite3_file> { // SHIELD
        let mut file: *mut ffi::sqlite3_file = std::ptr::null_mut();
        let rc = unsafe {
            ffi::sqlite3_file_control(
                self.conn.handle(),
                c"main".as_ptr(),
                ffi::SQLITE_FCNTL_FILE_POINTER,
                (&mut file as *mut *mut ffi::sqlite3_file).cast(),
            )
        };
        if rc != ffi::SQLITE_OK || file.is_null() {
            return Err(std::io::Error::other("no main database file").into());
        }
        Ok(file)
    }

    fn is_being_written(&self) -> Result<bool> { // SHIELD
        self.conn.busy_timeout(Self::LOCK_PROBE).map_err(sql_err)?; // SHIELD
        let begun = self.conn.execute_batch("BEGIN IMMEDIATE").map_err(sql_err); // SHIELD
        self.conn // SHIELD
            .busy_timeout(Self::DEFAULT_BUSY_TIMEOUT)
            .map_err(sql_err)?;
        match begun {
            Ok(()) => rollback(&self.conn).map(|()| false), // SHIELD
            Err(error) if is_sqlite_busy_error(&error) => Ok(true), // SHIELD
            Err(error) => Err(error),
        }
    }

    fn must_put_off_checkpoint(&mut self) -> Result<bool> { // SHIELD
        let busy = self.is_being_written()?; // SHIELD
        self.last_sync_timing.checkpoint_busy_errors = u64::from(busy); // SHIELD
        Ok(busy) // SHIELD
    }

    fn checkpoint_if_needed(&mut self, orig_wal_size: i64, new_wal_size: i64) -> Result<()> {
        if self.page_size == 0 {
            return Ok(());
        }

        if self.truncate_page_n > 0 {
            let relative = if self.last_db_pages > RELATIVE_TRUNCATE_PAGES {
                self.last_db_pages
            } else {
                0
            };
            let threshold = self.truncate_page_n.max(relative);
            if orig_wal_size >= calc_wal_size(self.page_size, threshold) {
                self.last_sync_timing.checkpoint_trigger = "truncate_threshold"; // SHIELD
                if self.must_put_off_checkpoint()? { // SHIELD
                    return Ok(());
                }
                return match self.checkpoint(CheckpointMode::Truncate) { // SHIELD
                    Err(error) if is_sqlite_busy_error(&error) => Ok(()), // SHIELD
                    done => done, // SHIELD
                }; // SHIELD
            }
        }

        let backfilled_through = self.checkpointed_wal_offset.clamp(
            WAL_HEADER_SIZE as i64,
            new_wal_size.max(WAL_HEADER_SIZE as i64),
        );
        let threshold =
            calc_wal_size(self.page_size, self.min_checkpoint_page_n) - WAL_HEADER_SIZE as i64;
        if new_wal_size - backfilled_through >= threshold {
            self.last_sync_timing.checkpoint_trigger = "backfill_threshold"; // SHIELD
            return self.checkpoint_passive_swallowing_busy();
        }

        if self.checkpoint_interval > Duration::ZERO && self.synced_since_checkpoint {
            let elapsed = self.host.file_age(&self.path)?;
            if elapsed > self.checkpoint_interval && new_wal_size > calc_wal_size(self.page_size, 1)
            {
                self.last_sync_timing.checkpoint_trigger = "interval"; // SHIELD
                return self.checkpoint_passive_swallowing_busy();
            }
        }

        Ok(())
    }

    fn checkpoint_passive_swallowing_busy(&mut self) -> Result<()> {
        if self.must_put_off_checkpoint()? { // SHIELD
            return Ok(());
        }
        match self.checkpoint(CheckpointMode::Passive) {
            Ok(()) => Ok(()),
            Err(e) if is_sqlite_busy_error(&e) => {
                self.last_sync_timing.checkpoint_runs = 1;
                self.last_sync_timing.checkpoint_busy_errors = 1;
                Ok(())
            }
            Err(e) => Err(e),
        }
    }

    pub fn checkpoint(&mut self, mode: CheckpointMode) -> Result<()> {
        let pre_sync_start = crate::host::telemetry_us(); // SHIELD
        self.prepare()?; // SHIELD

        let hdr = self.wal_header_bytes()?;
        step("checkpoint: header read")?; // SHIELD

        let pre_sync = self.verify_and_sync(None); // SHIELD
        self.last_sync_timing.checkpoint_pre_sync_us += // SHIELD
            crate::host::telemetry_us().saturating_sub(pre_sync_start); // SHIELD
        pre_sync?; // SHIELD
        step("checkpoint: end copied")?; // SHIELD

        let barrier_start = crate::host::telemetry_us(); // SHIELD
        let pragma = if mode == CheckpointMode::Passive {
            self.exec_passive_checkpoint() // SHIELD
        } else { // SHIELD
            self.exec_checkpoint(mode) // SHIELD
        }; // SHIELD
        self.last_sync_timing.checkpoint_barrier_us += // SHIELD
            crate::host::telemetry_us().saturating_sub(barrier_start); // SHIELD
        let pragma = pragma?; // SHIELD
        self.last_sync_timing.checkpoint_runs = 1;
        self.last_sync_timing.checkpoint_wal_frames = pragma.wal_frames.max(0) as u64;
        self.last_sync_timing.checkpoint_backfilled = pragma.backfilled.max(0) as u64;
        self.last_sync_timing.checkpoint_busy = u64::from(pragma.busy != 0);
        let frame_size = self.page_size as i64 + WAL_FRAME_HEADER_SIZE as i64;
        self.checkpointed_wal_offset =
            WAL_HEADER_SIZE as i64 + pragma.backfilled.max(0) * frame_size;
        step("checkpoint: done")?; // SHIELD

        let sequence_start = crate::host::telemetry_us(); // SHIELD
        let written = self // SHIELD
            .conn
            .execute_batch(
                "INSERT INTO _litestream_seq (id, seq) VALUES (1, 1) \
                 ON CONFLICT (id) DO UPDATE SET seq = seq + 1",
            )
            .map_err(sql_err); // SHIELD
        self.last_sync_timing.checkpoint_sequence_write_us += // SHIELD
            crate::host::telemetry_us().saturating_sub(sequence_start); // SHIELD
        written?; // SHIELD
        step("checkpoint: row written")?; // SHIELD

        let other = self.wal_header_bytes()?;
        if hdr == other {
            self.synced_since_checkpoint = false;
            return Ok(());
        }
        self.last_sync_timing.checkpoint_restarts = 1;

        let lock_start = crate::host::telemetry_us(); // SHIELD
        let locked = self.take_write_lock(); // SHIELD
        let lock_end = crate::host::telemetry_us(); // SHIELD
        self.last_sync_timing.checkpoint_restart_lock_us += lock_end.saturating_sub(lock_start); // SHIELD
        locked?; // SHIELD
        let copied = step("checkpoint: started over").and_then(|()| self.verify_and_sync(None)); // SHIELD
        self.last_sync_timing.checkpoint_restart_sync_us += // SHIELD
            crate::host::telemetry_us().saturating_sub(lock_end); // SHIELD
        let rolled_back = rollback(&self.conn); // SHIELD
        copied?; // SHIELD
        rolled_back?; // SHIELD

        self.synced_since_checkpoint = false;
        Ok(())
    }

    fn exec_passive_checkpoint(&mut self) -> Result<CheckpointPragma> { // SHIELD
        let lock_start = crate::host::telemetry_us(); // SHIELD
        let barrier = self.take_write_lock(); // SHIELD
        let lock_end = crate::host::telemetry_us(); // SHIELD
        self.last_sync_timing.passive_lock_us += lock_end.saturating_sub(lock_start); // SHIELD
        barrier?; // SHIELD

        let result = (|| -> Result<CheckpointPragma> {
            step("passive: barrier held")?; // SHIELD
            self.verify_and_sync(None)?;
            self.last_sync_timing.passive_seal_us += // SHIELD
                crate::host::telemetry_us().saturating_sub(lock_end); // SHIELD
            step("passive: sealed")?; // SHIELD

            self.release_read_lock()?;
            let pragma_start = crate::host::telemetry_us(); // SHIELD
            let pragma = step("passive: lock released") // SHIELD
                .and_then(|()| run_checkpoint_pragma(&self.rtx_conn, CheckpointMode::Passive)); // SHIELD
            let pragma_end = crate::host::telemetry_us(); // SHIELD
            self.last_sync_timing.passive_pragma_us += pragma_end.saturating_sub(pragma_start); // SHIELD
            let held = step("passive: backfilled").and_then(|()| self.acquire_read_lock()); // SHIELD
            self.last_sync_timing.passive_restore_us += // SHIELD
                crate::host::telemetry_us().saturating_sub(pragma_end); // SHIELD
            held?; // SHIELD
            self.unsealed = false; // SHIELD
            step("passive: lock held again")?; // SHIELD
            pragma // SHIELD
        })(); // SHIELD

        let rolled_back = rollback(&self.conn); // SHIELD
        let pragma = result?; // SHIELD
        rolled_back?; // SHIELD
        step("passive: barrier gone")?; // SHIELD
        Ok(pragma) // SHIELD
    }

    fn exec_checkpoint(&mut self, mode: CheckpointMode) -> Result<CheckpointPragma> {
        self.release_read_lock()?;
        let result = step("checkpoint: lock released") // SHIELD
            .and_then(|()| run_checkpoint_pragma(&self.conn, mode)); // SHIELD

        let reacquire = step("checkpoint: log emptied").and_then(|()| self.acquire_read_lock()); // SHIELD
        match (result, reacquire) {
            (Ok(pragma), Ok(())) => Ok(pragma),
            (Ok(_), Err(e)) => Err(e),
            (Err(e), _) => Err(e),
        }
    }

    pub fn crc64(&mut self) -> Result<(u64, Pos)> {
        self.checkpoint(CheckpointMode::Restart)?;

        let pos = self.pos()?;

        let pages = self.db_file_size()? / i64::from(self.page_size);
        let mut h = Crc64::new();
        for pgno in 1..=u32::try_from(pages).expect("page count") {
            h.update(&self.read_db_page(pgno)?);
        }
        Ok((h.sum64(), pos))
    }

    pub fn snapshot_to_writer<W: std::io::Write>(&mut self, w: &mut W) -> Result<Pos> {
        if self.page_size == 0 {
            return Err(Error::Other(
                "db not ready: page size not initialized".into(),
            ));
        }

        self.prepare()?; // SHIELD
        let pos = self.pos()?;

        let mut read = self.read_whole_database()?; // SHIELD
        if read.is_none() { // SHIELD
            read = self.read_whole_database()?; // SHIELD
        } // SHIELD
        let Some((pages, commit, wal_offset, sz, (salt1, salt2))) = read else { // SHIELD
            return Err(Error::Other(
                "the log started over twice while it was read".into(), // SHIELD
            )); // SHIELD
        }; // SHIELD

        let lock = lock_pgno(self.page_size);
        let mut rolling: crate::Checksum = crate::CHECKSUM_FLAG;
        for (p, d) in &pages {
            if *p != lock {
                rolling = crate::CHECKSUM_FLAG | (rolling ^ ltx::checksum_page(*p, d));
            }
        }

        let header = ltx::Header {
            version: ltx::VERSION,
            flags: 0,
            page_size: self.page_size,
            commit,
            min_txid: TXID(1),
            max_txid: pos.txid,
            timestamp: self.host.now_unix_millis(),
            pre_apply_checksum: 0,
            wal_offset,
            wal_size: sz,
            wal_salt1: salt1,
            wal_salt2: salt2,
            node_id: 0,
        };

        let encoded = ltx::encode_file(&header, &pages, rolling)?;
        w.write_all(&encoded)?;

        Ok(Pos::new(pos.txid, rolling))
    }

    #[allow(clippy::type_complexity)] // SHIELD
    fn read_whole_database( // SHIELD
        &mut self, // SHIELD
    ) -> Result<Option<(Vec<(u32, Vec<u8>)>, u32, i64, i64, (u32, u32))>> { // SHIELD
        let info = self.sync_info(self.log_index()?, WAL_HEADER_SIZE as i64); // SHIELD
        let db_size = self.db_file_size()?;
        let mut commit = (db_size / self.page_size as i64) as u32;
        let wal = WalImage::whole(self.host.read(&self.wal_path())?, info.end); // SHIELD
        let mut page_map = HashMap::new(); // SHIELD
        let mut salts = (0, 0); // SHIELD
        if wal.bytes.len() < WAL_HEADER_SIZE { // SHIELD
            if info.end > info.offset { // SHIELD
                return Ok(None);
            }
        } else {
            salts = (info.salt1, info.salt2); // SHIELD
            if info.end > info.offset { // SHIELD
                let mut rd = WalReader::new(&wal.bytes).map_err(Error::from)?;
                let (pages, end, pages_then) = rd.page_map().map_err(Error::from)?; // SHIELD
                if end != info.end || rd.salt() != salts { // SHIELD
                    return Ok(None);
                }
                (page_map, commit) = (pages, pages_then); // SHIELD
            } // SHIELD
        } // SHIELD
        let pages = self.collect_snapshot_pages(&wal, &page_map, commit)?;
        if !self.log_is_still(&info)? { // SHIELD
            return Ok(None);
        }
        let size = info.end - info.offset; // SHIELD
        Ok(Some((pages, commit, info.offset, size, salts))) // SHIELD
    }

    pub fn close(mut self) -> Result<()> {
        self.release_read_lock()?;
        Ok(())
    }
}

fn run_checkpoint_pragma(conn: &Connection, mode: CheckpointMode) -> Result<CheckpointPragma> { // SHIELD
    let sql = format!("PRAGMA wal_checkpoint({mode})");
    conn.prepare_cached(&sql)
        .map_err(sql_err)?
        .query_row([], |row| {
            Ok(CheckpointPragma {
                busy: row.get::<_, i64>(0)?,
                wal_frames: row.get::<_, i64>(1)?,
                backfilled: row.get::<_, i64>(2)?,
            })
        })
        .map_err(sql_err)
}

#[cfg(debug_assertions)]
type StepHook = Box<dyn FnMut(&'static str) -> Result<()>>; // SHIELD

#[cfg(debug_assertions)]
thread_local! {
    static AT_STEP: std::cell::RefCell<Option<StepHook>> = const { std::cell::RefCell::new(None) }; // SHIELD
}

#[cfg(debug_assertions)]
fn step(name: &'static str) -> Result<()> { // SHIELD
    let Some(mut hook) = AT_STEP.with(|place| place.borrow_mut().take()) else { // SHIELD
        return Ok(());
    };
    let done = hook(name); // SHIELD
    AT_STEP.with(|place| *place.borrow_mut() = Some(hook)); // SHIELD
    done // SHIELD
} // SHIELD

#[cfg(not(debug_assertions))] // SHIELD
#[inline(always)] // SHIELD
fn step(_name: &'static str) -> Result<()> { // SHIELD
    Ok(())
}

fn calc_wal_size(page_size: u32, page_n: u32) -> i64 {
    WAL_HEADER_SIZE as i64 + (WAL_FRAME_HEADER_SIZE as i64 + page_size as i64) * page_n as i64
}

fn is_sqlite_busy_error(err: &Error) -> bool {
    if let Error::Other(b) = err {
        if let Some(re) = b.downcast_ref::<rusqlite::Error>() {
            if let Some(code) = re.sqlite_error_code() {
                if code == rusqlite::ErrorCode::DatabaseBusy
                    || code == rusqlite::ErrorCode::DatabaseLocked
                {
                    return true;
                }
            }
        }
    }
    let s = err.to_string();
    s.contains("database is locked") || s.contains("SQLITE_BUSY")
}

#[cfg_attr(not(test), allow(dead_code))]
fn is_disk_full_error(err_msg: &str) -> bool {
    let s = err_msg.to_lowercase();
    s.contains("no space left on device")
        || s.contains("disk quota exceeded")
        || s.contains("enospc")
        || s.contains("edquot")
}

fn rollback(conn: &Connection) -> Result<()> {
    match conn
        .prepare_cached("ROLLBACK")
        .and_then(|mut statement| statement.execute([]).map(|_| ()))
    {
        Ok(()) => Ok(()),
        Err(e) => {
            let msg = e.to_string();
            if msg.contains("transaction has already been committed or rolled back")
                || msg.contains("no transaction is active")
                || msg.contains("cannot rollback")
            {
                Ok(())
            } else {
                Err(sql_err(e))
            }
        }
    }
}

fn read_wal_header(host: &crate::LtxHost, path: &Path) -> Result<[u8; WAL_HEADER_SIZE]> {
    let mut file = host.open(path)?;
    let bytes = file.read_exact_at(0, WAL_HEADER_SIZE)?;
    Ok(bytes
        .try_into()
        .expect("the exact read has the header size"))
}

struct WalImage {
    bytes: Vec<u8>,
    tail_base: usize,
    file_len: usize,
}

impl WalImage {
    fn whole(mut bytes: Vec<u8>, end: i64) -> Self { // SHIELD
        let file_len = bytes.len();
        bytes.truncate(end as usize); // SHIELD
        Self {
            bytes,
            tail_base: 0,
            file_len,
        }
    }

    fn reader_at(
        &self,
        offset: i64,
        salt1: u32,
        salt2: u32,
    ) -> std::result::Result<WalReader<'_>, crate::wal::WalError> {
        if self.tail_base == 0 {
            WalReader::new_with_offset(&self.bytes, offset, salt1, salt2)
        } else {
            WalReader::new_with_offset_over_tail(
                &self.bytes,
                self.tail_base as i64,
                offset,
                salt1,
                salt2,
            )
        }
    }

    fn slice(&self, offset: i64, n: usize) -> Option<&[u8]> {
        if offset < 0 {
            return None;
        }
        let offset = offset as usize;
        let start = if self.tail_base == 0 || offset < WAL_HEADER_SIZE {
            offset
        } else {
            WAL_HEADER_SIZE + offset.checked_sub(self.tail_base)?
        };
        let end = start.checked_add(n)?;
        (end <= self.bytes.len()).then(|| &self.bytes[start..end])
    }

    fn page(&self, offset: i64, page_size: u32) -> Result<&[u8]> { // SHIELD
        self.slice(offset + WAL_FRAME_HEADER_SIZE as i64, page_size as usize)
            .ok_or_else(|| {
                Error::Io(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    format!("short read wal page @ {offset}"),
                ))
            })
    }
}

fn changed_pages( // SHIELD
    page_map: &HashMap<u32, i64>,
    prev_commit: u32,
    commit: u32,
    lock: u32,
) -> Vec<u32> { // SHIELD
    let mut numbers: Vec<u32> = page_map.keys().copied().collect(); // SHIELD
    numbers.extend( // SHIELD
        (prev_commit + 1..=commit).filter(|pgno| *pgno != lock && !page_map.contains_key(pgno)), // SHIELD
    ); // SHIELD
    numbers.sort_unstable(); // SHIELD
    numbers // SHIELD
} // SHIELD

fn last_l0_header( // SHIELD
    wal: &WalImage,
    info: &SyncInfo, // SHIELD
    wal_size: i64,
    (wal_salt1, wal_salt2): (u32, u32), // SHIELD
    commit: u32, // SHIELD
    max_offset: i64, // SHIELD
    page_size: u32,
) -> LastL0Header { // SHIELD
    let frame_size = page_size as i64 + WAL_FRAME_HEADER_SIZE as i64; // SHIELD
    let final_frame_offset = max_offset - frame_size;
    let (final_pgno, final_page) = match (final_frame_offset >= WAL_HEADER_SIZE as i64)
        .then(|| wal.slice(final_frame_offset, frame_size as usize))
        .flatten()
    {
        Some(frame) => (be_u32(&frame[0..]), frame[WAL_FRAME_HEADER_SIZE..].to_vec()),
        None => (0, Vec::new()),
    };
    LastL0Header {
        wal_offset: info.offset,
        wal_size,
        wal_salt1,
        wal_salt2,
        commit,
        final_pgno,
        final_page,
    }
}

struct Written { // SHIELD
    post: Checksum, // SHIELD
    size: u64, // SHIELD
    fsync_us: u64,
    changed: Vec<(u32, Checksum)>, // SHIELD
} // SHIELD

struct PackageFile { // SHIELD
    file: crate::HostFile, // SHIELD
    size: u64, // SHIELD
} // SHIELD

impl std::io::Write for PackageFile { // SHIELD
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.file.write_all(bytes)?; // SHIELD
        self.size += bytes.len() as u64; // SHIELD
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn write_file_atomic(
    host: &crate::LtxHost,
    tmp_path: &str,
    final_path: &str,
    data: &[u8],
) -> Result<u64> {
    let result = (|| -> Result<u64> {
        let mut file = host.create(Path::new(tmp_path))?;
        file.write_all(data)?;
        let fsync = crate::host::telemetry_us();
        file.sync_all()?;
        let fsync_us = crate::host::telemetry_us().saturating_sub(fsync);
        drop(file);
        host.rename(Path::new(tmp_path), Path::new(final_path))?;
        Ok(fsync_us)
    })();
    if result.is_err() {
        let _ = host.remove_file(Path::new(tmp_path));
    }
    result
}

fn remove_tmp_files(host: &crate::LtxHost, root: &Path) -> Result<()> {
    fn walk(host: &crate::LtxHost, dir: &Path) {
        let entries = match host.read_dir(dir) {
            Ok(e) => e,
            Err(_) => return,
        };
        for ent in entries {
            let path = ent.path;
            if ent.is_dir {
                walk(host, &path);
            } else if path.extension().and_then(|e| e.to_str()) == Some("tmp") {
                let _ = host.remove_file(&path);
            }
        }
    }
    walk(host, root);
    Ok(())
}

fn system_time_from_unix_millis(milliseconds: i64) -> SystemTime {
    if milliseconds >= 0 {
        UNIX_EPOCH + Duration::from_millis(milliseconds as u64)
    } else {
        UNIX_EPOCH - Duration::from_millis(milliseconds.unsigned_abs())
    }
}

#[inline]
fn be_u32(b: &[u8]) -> u32 {
    u32::from_be_bytes([b[0], b[1], b[2], b[3]])
}

#[doc(hidden)]
pub mod internal {
    pub fn lookaside_used_while_preparing(db: &super::Db) -> super::Result<(i32, i32)> {
        fn current(conn: &rusqlite::Connection) -> super::Result<i32> {
            let mut statement = std::ptr::null_mut();
            let result = unsafe {
                rusqlite::ffi::sqlite3_prepare_v2(
                    conn.handle(),
                    c"SELECT 1".as_ptr(),
                    -1,
                    &mut statement,
                    std::ptr::null_mut(),
                )
            };
            if result != rusqlite::ffi::SQLITE_OK {
                return Err(super::Error::Other(
                    "failed to prepare lookaside probe".into(),
                ));
            }

            let mut active = 0;
            let mut highwater = 0;
            let result = unsafe {
                rusqlite::ffi::sqlite3_db_status(
                    conn.handle(),
                    rusqlite::ffi::SQLITE_DBSTATUS_LOOKASIDE_USED,
                    &mut active,
                    &mut highwater,
                    0,
                )
            };
            unsafe { rusqlite::ffi::sqlite3_finalize(statement) };
            if result != rusqlite::ffi::SQLITE_OK {
                return Err(super::Error::Other(
                    "failed to read SQLite lookaside status".into(),
                ));
            }
            Ok(active)
        }

        Ok((current(&db.conn)?, current(&db.rtx_conn)?))
    }

    pub fn count_sql_compilations(db: &super::Db) -> std::sync::Arc<std::sync::atomic::AtomicU64> {
        use rusqlite::hooks::{AuthContext, Authorization};
        let counter = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
        for conn in [&db.conn, &db.rtx_conn] {
            let counter = counter.clone();
            conn.authorizer(Some(move |_: AuthContext<'_>| {
                counter.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                Authorization::Allow
            }));
        }
        counter
    }

    use super::*;

    pub struct VerifyInfo {
        inner: SyncInfo,
        pub offset: i64,
        pub prev_commit: u32,
        pub snapshotting: bool,
        pub reason: String,
    }

    pub fn calc_wal_size(page_size: u32, page_n: u32) -> i64 {
        super::calc_wal_size(page_size, page_n)
    }

    pub fn is_sqlite_busy_error(error: &Error) -> bool {
        super::is_sqlite_busy_error(error)
    }

    pub fn is_disk_full_error(message: &str) -> bool {
        super::is_disk_full_error(message)
    }

    pub fn read_lock_held(db: &Db) -> bool {
        db.read_lock_held
    }

    pub fn sync_with_verify_hook(db: &mut Db, hook: impl FnOnce() + 'static) -> Result<()> {
        db.sync_with_verify_hook(Some(Box::new(hook)))
    }

    pub fn wal_journal_mode(db: &Db) -> Result<String> {
        db.conn
            .query_row("PRAGMA journal_mode", [], |row| row.get(0))
            .map_err(sql_err)
    }

    pub fn wal_autocheckpoint(db: &Db) -> Result<i64> {
        db.conn
            .query_row("PRAGMA wal_autocheckpoint", [], |row| row.get(0))
            .map_err(sql_err)
    }

    pub fn writer_cache_size(db: &Db) -> Result<i64> {
        db.conn
            .query_row("PRAGMA cache_size", [], |row| row.get(0))
            .map_err(sql_err)
    }

    pub fn read_lock_connection_cache_size(db: &Db) -> Result<i64> {
        db.rtx_conn
            .query_row("PRAGMA cache_size", [], |row| row.get(0))
            .map_err(sql_err)
    }

    pub fn rollback_read_lock_connection(db: &Db) -> Result<()> {
        db.rtx_conn.execute_batch("ROLLBACK").map_err(sql_err)
    }

    pub fn release_read_lock(db: &mut Db) -> Result<()> {
        db.release_read_lock()
    }

    pub fn acquire_read_lock(db: &mut Db) -> Result<()> {
        db.acquire_read_lock()
    }

    pub fn verify(db: &mut Db) -> Result<VerifyInfo> {
        let inner = db.verify()?;
        Ok(VerifyInfo {
            offset: inner.offset,
            prev_commit: inner.prev_commit,
            snapshotting: inner.snapshotting,
            reason: inner.reason.clone(),
            inner,
        })
    }

    pub fn sync_inner(db: &mut Db, info: VerifyInfo) -> Result<bool> {
        Ok(db.sync_inner(info.inner)? == Copied::File) // SHIELD
    }

    pub fn read_wal_header(db: &Db) -> Result<[u8; WAL_HEADER_SIZE]> {
        super::read_wal_header(&db.host, &db.wal_path())
    }

    pub fn invalidate_pos_cache(db: &mut Db) {
        db.invalidate_pos_cache();
    }

    pub fn ltx_level_dir(db: &Db, level: u32) -> String {
        db.ltx_level_dir(level)
    }

    #[cfg(debug_assertions)]
    pub fn at_steps(hook: Option<Box<dyn FnMut(&'static str) -> Result<()>>>) { // SHIELD
        AT_STEP.with(|place| *place.borrow_mut() = hook); // SHIELD
    } // SHIELD

    #[cfg(debug_assertions)]
    type Act = Box<dyn FnOnce() + Send>; // SHIELD

    #[cfg(debug_assertions)]
    fn once_at(mut acts: Vec<(&'static str, Act)>) { // SHIELD
        at_steps(Some(Box::new(move |step| { // SHIELD
            if let Some(at) = acts.iter().position(|(name, _)| *name == step) { // SHIELD
                acts.remove(at).1(); // SHIELD
            } // SHIELD
            Ok(()) // SHIELD
        }))); // SHIELD
    } // SHIELD

    #[cfg(debug_assertions)]
    pub fn checkpoint_passive_with_unlocked_hook(
        db: &mut Db,
        hook: Box<dyn FnOnce() + Send>,
    ) -> Result<()> {
        once_at(vec![("checkpoint: end copied", hook)]); // SHIELD
        let done = db.checkpoint(CheckpointMode::Passive); // SHIELD
        at_steps(None); // SHIELD
        done // SHIELD
    } // SHIELD

    #[cfg(debug_assertions)]
    pub fn checkpoint_truncate_with_hooks( // SHIELD
        db: &mut Db, // SHIELD
        before: Box<dyn FnOnce() + Send>, // SHIELD
        after: Box<dyn FnOnce() + Send>, // SHIELD
    ) -> Result<()> {
        once_at(vec![ // SHIELD
            ("checkpoint: end copied", before), // SHIELD
            ("checkpoint: done", after), // SHIELD
        ]); // SHIELD
        let done = db.checkpoint(CheckpointMode::Truncate); // SHIELD
        at_steps(None); // SHIELD
        done // SHIELD
    } // SHIELD

    #[cfg(debug_assertions)]
    pub fn after_next_truncate(_db: &mut Db, hook: Box<dyn FnOnce() + Send>) { // SHIELD
        once_at(vec![("checkpoint: done", hook)]); // SHIELD
    }

    pub fn be_u32(bytes: &[u8]) -> u32 {
        super::be_u32(bytes)
    }
}

pub fn continued_epoch(header: &ltx::Header) -> Option<u64> { // SHIELD
    std::num::NonZeroU64::new(header.node_id).map(std::num::NonZeroU64::get) // SHIELD
} // SHIELD
