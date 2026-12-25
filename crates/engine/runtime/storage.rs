// Lines that end in "SHIELD" are new or changed by Reactive Technologies LLC,
// Copyright 2026. What is new in them is under the PolyForm Shield License 1.0.0
// only: see LICENSE at the top of the repository. The other lines stay under the
// licenses that NOTICE and THIRD-PARTY-NOTICES.txt name.

#![allow(clippy::disallowed_methods)]

use anyhow::Context as _;
use cellobjects_ltx::SavePosition; // SHIELD
use rusqlite::{Connection, OptionalExtension};
use std::cell::RefCell;
use std::collections::{HashMap, HashSet};
use std::ffi::{CStr, CString};
use std::ops::Bound;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

pub(crate) fn alarm_snapshot(
    scope: &str,
) -> anyhow::Result<cellobjects_engine_logic::wake::AlarmSnapshot> { // SHIELD
    let replicated = dbs(|dbs| { // SHIELD
        dbs.borrow()
            .get(scope)
            .filter(|cell| cell.replicated_wake) // SHIELD
            .map(|cell| cell.epoch) // SHIELD
    }); // SHIELD
    let Some(epoch) = replicated else { // SHIELD
        return Ok(cellobjects_engine_logic::wake::AlarmSnapshot::without_wake( // SHIELD
            alarm_state(scope)?.map(|(at_ms, _)| at_ms), // SHIELD
        ));
    };
    with_open(scope, |cell| { // SHIELD
        committed_alarm(&cell.connection, scope, epoch, cell.position()) // SHIELD
    }) // SHIELD
    .context("alarm snapshot has no open cell")? // SHIELD
} // SHIELD

fn committed_alarm( // SHIELD
    c: &Connection,
    scope: &str,
    epoch: u64,
    position: u64,
) -> anyhow::Result<cellobjects_engine_logic::wake::AlarmSnapshot> { // SHIELD
    anyhow::ensure!(
        c.is_autocommit(),
        "alarm snapshot requires a committed transaction" // SHIELD
    ); // SHIELD
    ensure_no_unfinished_write_cursor(c)?;
    anyhow::ensure!(epoch > 0, "alarm writer epoch must be positive"); // SHIELD
    let at_ms: Option<i64> = c // SHIELD
        .query_row(
            "SELECT at_ms FROM _cf_ALARM WHERE scope=?1",
            [scope],
            |row| row.get(0),
        )
        .optional()?
        .flatten();
    Ok(cellobjects_engine_logic::wake::AlarmSnapshot::committed( // SHIELD
        at_ms, // SHIELD
        cellobjects_engine_logic::wake::AlarmSource { // SHIELD
            id: cellobjects_engine_logic::wake::PublicationId { // SHIELD
                epoch, // SHIELD
                sequence: position, // SHIELD
            }, // SHIELD
            position, // SHIELD
        }, // SHIELD
    )) // SHIELD
}

#[derive(Default)]
pub struct Cells {
    dbs: RefCell<HashMap<String, OpenCell>>,
    active_alarms: RefCell<HashMap<String, ActiveAlarm>>,
    alarm_moves: RefCell<HashMap<String, cellobjects_engine_logic::wake::AlarmSnapshot>>, // SHIELD
    alarm_dirty: RefCell<HashSet<String>>,
    alarm_deferred: RefCell<HashMap<String, Vec<Option<crate::engine_api::RequestId>>>>, // SHIELD
    sync_list_cursors: RefCell<HashMap<u64, SyncListCursor>>,
    sql_cursors: RefCell<HashMap<u64, SqlCursor>>,
    sql_statement_caches: RefCell<HashMap<String, SqlStatementCache>>,
    sql_critical_errors: RefCell<HashMap<String, String>>,
    isolate: std::cell::OnceCell<crate::js::IsolateTurns>, // SHIELD
    turn: std::cell::Cell<u64>, // SHIELD
}

struct OpenCell {
    connection: Connection,
    epoch: u64,
    replicated_wake: bool,
    backing: StorageBacking,
    position: SavePosition, // SHIELD
    committed: std::sync::Arc<std::sync::atomic::AtomicBool>, // SHIELD
    published_position: Option<u64>,
    synchronous: (u32, u64), // SHIELD
} // SHIELD

impl OpenCell { // SHIELD
    fn torn(&self, scope: &str, turn_is_over: bool) -> bool { // SHIELD
        let (running, turn) = self.synchronous; // SHIELD
        if running > 0 && (turn_is_over || cells(|cells| cells.turn.get()) != turn) { // SHIELD
            return true; // SHIELD
        } // SHIELD
        running == 0 && !self.connection.is_autocommit() && !crate::js::transaction_runs(scope) // SHIELD
    } // SHIELD

    fn ensure_whole(&self, scope: &str) -> anyhow::Result<()> { // SHIELD
        if self.torn(scope, false) { // SHIELD
            reset(self.object(scope)); // SHIELD
            anyhow::bail!("{TORN}"); // SHIELD
        } // SHIELD
        Ok(()) // SHIELD
    } // SHIELD

    fn object<'a>(&'a self, scope: &'a str) -> &'a str { // SHIELD
        match &self.backing { // SHIELD
            StorageBacking::File { .. } => scope, // SHIELD
            StorageBacking::Embedded { root_scope, .. } => root_scope, // SHIELD
        } // SHIELD
    } // SHIELD
} // SHIELD

fn reset(object: &str) { // SHIELD
    cells(|cells| { // SHIELD
        if let Some(isolate) = cells.isolate.get() { // SHIELD
            isolate.reset(object, TORN); // SHIELD
        } // SHIELD
    }); // SHIELD
} // SHIELD

pub(crate) const TORN: &str = "the Durable Object was reset: its code was stopped in the middle of a transaction"; // SHIELD

enum StorageBacking {
    File {
        path: String,
        root_scope: String,
        facet_path: Vec<String>,
    },
    Embedded {
        stream: String,
        root_path: String,
        root_scope: String,
        facet_path: Vec<String>,
        opening: u64,
        root_position: u64,
        root_observed: Option<u64>,
    },
}

#[derive(Clone)]
pub(crate) struct StorageIdentity {
    pub root_path: String,
    pub root_scope: String,
    pub facet_path: Vec<String>,
    pub epoch: u64,
    pub root_position: u64,
    pub root_observed: Option<u64>,
}

#[derive(Clone)]
pub(crate) struct RootGate {
    pub cell: String,
    pub stream: String,
    pub epoch: u64,
    pub position: u64,
    pub observed: Option<u64>,
}

const KV_GET_SQL: &str = "SELECT v FROM _cf_KV WHERE scope=?1 AND k=?2";
const KV_PUT_SQL: &str = "INSERT INTO _cf_KV(scope,k,v) VALUES(?1,?2,?3) \
     ON CONFLICT(scope,k) DO UPDATE SET v=excluded.v";
const KV_DELETE_SQL: &str = "DELETE FROM _cf_KV WHERE scope=?1 AND k=?2";

unsafe impl Send for Cells {}

thread_local! {
    static CURRENT_CELLS: std::cell::Cell<*const Cells> =
        const { std::cell::Cell::new(std::ptr::null()) };
}

impl Cells {
    pub fn install(&self) -> Installed {
        self.turn.set(self.turn.get() + 1); // SHIELD
        Installed(CURRENT_CELLS.replace(self))
    }

    pub(crate) fn of_isolate(self, isolate: crate::js::IsolateTurns) -> Self { // SHIELD
        let _ = self.isolate.set(isolate); // SHIELD
        self // SHIELD
    }
}

pub struct Installed(*const Cells);

impl Drop for Installed {
    fn drop(&mut self) {
        end_torn();
        report_unasked_saves(); // SHIELD
        CURRENT_CELLS.set(self.0);
    }
}

pub(crate) fn end_torn() { // SHIELD
    let torn: Vec<(String, String)> = dbs(|cells| { // SHIELD
        let cells = cells.borrow(); // SHIELD
        let torn = cells.iter().filter(|(scope, cell)| cell.torn(scope, true)); // SHIELD
        torn.map(|(scope, cell)| (scope.clone(), cell.object(scope).to_string())).collect() // SHIELD
    }); // SHIELD
    for (scope, object) in torn { // SHIELD
        tracing::error!(event = "object_torn", cell = %object, %scope, "{TORN}"); // SHIELD
        if let Err(error) = rollback_left_open(&scope) { // SHIELD
            tracing::error!(event = "torn_not_rolled_back", %scope, error = %format!("{error:#}")); // SHIELD
        } // SHIELD
        reset(&object); // SHIELD
    } // SHIELD
} // SHIELD

pub(crate) fn transaction_sync(scope: &str, begins: bool) { // SHIELD
    let turn = cells(|cells| cells.turn.get()); // SHIELD
    dbs(|cells| { // SHIELD
        if let Some(cell) = cells.borrow_mut().get_mut(scope) { // SHIELD
            let running = cell.synchronous.0; // SHIELD
            cell.synchronous = match begins { // SHIELD
                true => (running + 1, turn), // SHIELD
                false => (running.saturating_sub(1), turn), // SHIELD
            }; // SHIELD
        } // SHIELD
    }); // SHIELD
} // SHIELD

fn report_unasked_saves() { // SHIELD
    for save in take_unasked_saves() { // SHIELD
        tracing::info!(target: "cotrace::cell", ev = "cell.save_unasked", cell = %save.cell, epoch = save.epoch, position = save.position); // SHIELD
        crate::host_channels::report_save(&save.cell, save.epoch, save.position); // SHIELD
    } // SHIELD
}

fn cells<T>(f: impl FnOnce(&Cells) -> T) -> T {
    let cells = CURRENT_CELLS.get();
    assert!(!cells.is_null(), "cell storage reached outside a turn");
    f(unsafe { &*cells })
}

fn dbs<T>(f: impl FnOnce(&RefCell<HashMap<String, OpenCell>>) -> T) -> T {
    cells(|c| f(&c.dbs))
}

fn active_alarms<T>(f: impl FnOnce(&RefCell<HashMap<String, ActiveAlarm>>) -> T) -> T {
    cells(|c| f(&c.active_alarms))
}

fn alarm_moves<T>(
    f: impl FnOnce(&RefCell<HashMap<String, cellobjects_engine_logic::wake::AlarmSnapshot>>) -> T, // SHIELD
) -> T {
    cells(|c| f(&c.alarm_moves))
}

fn alarm_dirty<T>(f: impl FnOnce(&RefCell<HashSet<String>>) -> T) -> T {
    cells(|c| f(&c.alarm_dirty))
}

fn alarm_deferred<T>( // SHIELD
    f: impl FnOnce(&mut HashMap<String, Vec<Option<crate::engine_api::RequestId>>>) -> T, // SHIELD
) -> T {
    cells(|c| f(&mut c.alarm_deferred.borrow_mut())) // SHIELD
}

fn sync_list_cursors<T>(f: impl FnOnce(&RefCell<HashMap<u64, SyncListCursor>>) -> T) -> T {
    cells(|c| f(&c.sync_list_cursors))
}

fn sql_cursors<T>(f: impl FnOnce(&RefCell<HashMap<u64, SqlCursor>>) -> T) -> T {
    cells(|c| f(&c.sql_cursors))
}

fn sql_statement_caches<T>(f: impl FnOnce(&RefCell<HashMap<String, SqlStatementCache>>) -> T) -> T {
    cells(|c| f(&c.sql_statement_caches))
}

fn sql_critical_errors<T>(f: impl FnOnce(&RefCell<HashMap<String, String>>) -> T) -> T {
    cells(|c| f(&c.sql_critical_errors))
}

const SQL_STATEMENT_CACHE_MAX_SIZE: usize = 128 * 1024;

#[derive(Clone, Copy)]
struct ActiveAlarm {
    fired_at_ms: i64,
    generation: Option<i64>,
    extra: i64,
}

struct SyncListCursor {
    scope: String,
    lower: Bound<String>,
    end: Option<String>,
    remaining: usize,
    reverse: bool,
}

struct SqlCursor {
    scope: String,
    database: *mut rusqlite::ffi::sqlite3,
    statement: *mut rusqlite::ffi::sqlite3_stmt,
    changes_before: u64,
    cache_query: Option<Arc<str>>,
}

#[derive(Default)]
struct SqlStatementCache {
    entries: HashMap<Arc<str>, CachedSqlStatement>,
    total_size: usize,
    clock: u64,
}

struct CachedSqlStatement {
    statement: *mut rusqlite::ffi::sqlite3_stmt,
    use_count: u64,
    size: usize,
    last_used: u64,
}

impl Drop for CachedSqlStatement {
    fn drop(&mut self) {
        if !self.statement.is_null() {
            unsafe {
                rusqlite::ffi::sqlite3_finalize(self.statement);
            }
        }
    }
}

impl Drop for SqlCursor {
    fn drop(&mut self) {
        if self.statement.is_null() {
            return;
        }
        let statement = std::mem::replace(&mut self.statement, std::ptr::null_mut());
        if let Some(query) = self.cache_query.take() {
            recycle_sql_statement(&self.scope, &query, statement);
        } else {
            unsafe {
                rusqlite::ffi::sqlite3_finalize(statement);
            }
        }
    }
}

#[doc(hidden)]
pub fn schema(c: &Connection) -> anyhow::Result<()> {
    c.pragma_update(None, "synchronous", "OFF")?;
    c.pragma_update(None, "journal_mode", "WAL")?;
    for (legacy, current) in [
        ("kv", "_cf_KV"),
        ("alarms", "_cf_ALARM"),
        ("cell_metadata", "_cf_METADATA"),
    ] {
        let exists = |name: &str| -> rusqlite::Result<bool> {
            c.query_row(
                "SELECT 1 FROM sqlite_schema WHERE type='table' AND name=?1",
                [name],
                |_| Ok(()),
            )
            .optional()
            .map(|found| found.is_some())
        };
        if exists(legacy)? && !exists(current)? {
            c.execute_batch(&format!("ALTER TABLE {legacy} RENAME TO {current}"))?;
        }
    }
    c.execute(
        "CREATE TABLE IF NOT EXISTS _cf_KV \
         (scope TEXT, k TEXT, v TEXT, PRIMARY KEY(scope,k))",
        [],
    )?;
    c.execute(
        "CREATE TABLE IF NOT EXISTS _cf_ALARM \
         (scope TEXT PRIMARY KEY, at_ms INTEGER, retry INTEGER DEFAULT 0, \
          counted_retry INTEGER NOT NULL DEFAULT 0, \
          generation INTEGER NOT NULL DEFAULT 0)",
        [],
    )?;
    c.execute(
        "CREATE TABLE IF NOT EXISTS _cf_METADATA \
         (scope TEXT PRIMARY KEY, actor_name TEXT)",
        [],
    )?;
    c.execute(
        "CREATE TABLE IF NOT EXISTS _cf_FACETS \
         (scope TEXT NOT NULL, path TEXT NOT NULL, image BLOB NOT NULL, \
          PRIMARY KEY(scope,path)) WITHOUT ROWID",
        [],
    )?;
    let alarm_columns = {
        let mut statement = c.prepare("PRAGMA table_info(_cf_ALARM)")?;
        let columns = statement.query_map([], |row| row.get::<_, String>(1))?;
        columns.collect::<rusqlite::Result<Vec<_>>>()?
    };
    if !alarm_columns.iter().any(|column| column == "generation") {
        c.execute(
            "ALTER TABLE _cf_ALARM ADD COLUMN generation INTEGER NOT NULL DEFAULT 0",
            [],
        )?;
    }
    if !alarm_columns.iter().any(|column| column == "counted_retry") {
        c.execute(
            "ALTER TABLE _cf_ALARM ADD COLUMN counted_retry INTEGER NOT NULL DEFAULT 0",
            [],
        )?;
    }
    c.pragma_update(None, "synchronous", "NORMAL")?;
    Ok(())
}

thread_local! {
    static USER_SQL: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

fn as_user_sql<T>(callback: impl FnOnce() -> T) -> T {
    USER_SQL.with(|flag| flag.set(true));
    let result = callback();
    USER_SQL.with(|flag| flag.set(false));
    result
}

fn is_reserved_sql_name(name: &str) -> bool {
    USER_SQL.with(std::cell::Cell::get)
        && (name
            .get(..4)
            .is_some_and(|prefix| prefix.eq_ignore_ascii_case("_cf_"))
            || cellobjects_ltx::db::is_control_table(name))
}

fn valid_sql_boolean(value: &str) -> bool {
    let value = value.trim();
    let value = value
        .strip_prefix('\'')
        .and_then(|value| value.strip_suffix('\''))
        .or_else(|| {
            value
                .strip_prefix('"')
                .and_then(|value| value.strip_suffix('"'))
        })
        .unwrap_or(value);
    matches!(
        value.to_ascii_lowercase().as_str(),
        "true" | "false" | "yes" | "no" | "on" | "off" | "1" | "0"
    )
}

fn valid_sql_i32(value: &str) -> bool {
    value.parse::<i32>().is_ok()
        || value
            .strip_prefix("0x")
            .or_else(|| value.strip_prefix("0X"))
            .and_then(|digits| u32::from_str_radix(digits, 16).ok())
            .is_some_and(|number| number <= i32::MAX as u32)
}

fn allowed_sql_pragma(name: &str, value: Option<&str>) -> bool {
    let name = name.to_ascii_lowercase();
    match name.as_str() {
        "data_version" | "schema_version" => value.is_none(),
        "case_sensitive_like"
        | "foreign_keys"
        | "defer_foreign_keys"
        | "ignore_check_constraints"
        | "legacy_alter_table"
        | "recursive_triggers"
        | "reverse_unordered_selects" => value.is_none_or(valid_sql_boolean),
        "table_info" | "table_xinfo" | "foreign_key_list" | "index_info" | "index_list"
        | "index_xinfo" => value.is_some_and(|name| !is_reserved_sql_name(name)),
        "foreign_key_check" | "table_list" => value.is_none_or(|name| !is_reserved_sql_name(name)), // SHIELD
        "quick_check" => {
            value.is_none_or(|value| value.parse::<u32>().is_ok() || !is_reserved_sql_name(value))
        }
        "optimize" => value.is_none_or(valid_sql_i32),
        _ => false,
    }
}

fn authorize_sql(context: rusqlite::hooks::AuthContext<'_>) -> rusqlite::hooks::Authorization {
    use rusqlite::hooks::{AuthAction, Authorization};

    let prohibited = match context.action {
        AuthAction::Transaction { .. }
        | AuthAction::Savepoint { .. }
        | AuthAction::Attach { .. }
        | AuthAction::Detach { .. }
        | AuthAction::CreateTempIndex { .. }
        | AuthAction::CreateTempTable { .. }
        | AuthAction::CreateTempTrigger { .. }
        | AuthAction::CreateTempView { .. }
        | AuthAction::DropTempIndex { .. }
        | AuthAction::DropTempTable { .. }
        | AuthAction::DropTempTrigger { .. }
        | AuthAction::DropTempView { .. } => true,
        AuthAction::Pragma {
            pragma_name,
            pragma_value,
        } => !allowed_sql_pragma(pragma_name, pragma_value),
        AuthAction::CreateVtable { module_name, .. } => {
            !module_name.eq_ignore_ascii_case("fts5")
                && !module_name.eq_ignore_ascii_case("fts5vocab")
                && !module_name.eq_ignore_ascii_case("vec0")
        }
        AuthAction::Function { function_name } => matches!(
            function_name.to_ascii_lowercase().as_str(),
            "load_extension" | "sqlite_version" | "sqlite_source_id"
        ),
        _ => false,
    };
    if prohibited {
        return Authorization::Deny;
    }

    let reserved = match context.action {
        AuthAction::Unknown { arg1, arg2, .. } => {
            arg1.is_some_and(is_reserved_sql_name) || arg2.is_some_and(is_reserved_sql_name)
        }
        AuthAction::CreateIndex {
            index_name,
            table_name,
        }
        | AuthAction::CreateTempIndex {
            index_name,
            table_name,
        }
        | AuthAction::DropIndex {
            index_name,
            table_name,
        }
        | AuthAction::DropTempIndex {
            index_name,
            table_name,
        } => is_reserved_sql_name(index_name) || is_reserved_sql_name(table_name),
        AuthAction::CreateTrigger {
            trigger_name,
            table_name,
        }
        | AuthAction::CreateTempTrigger {
            trigger_name,
            table_name,
        }
        | AuthAction::DropTrigger {
            trigger_name,
            table_name,
        }
        | AuthAction::DropTempTrigger {
            trigger_name,
            table_name,
        } => is_reserved_sql_name(trigger_name) || is_reserved_sql_name(table_name),
        AuthAction::CreateTable { table_name }
        | AuthAction::CreateTempTable { table_name }
        | AuthAction::Delete { table_name }
        | AuthAction::DropTable { table_name }
        | AuthAction::DropTempTable { table_name }
        | AuthAction::Insert { table_name } => is_reserved_sql_name(table_name),
        AuthAction::Analyze { .. } => false,
        AuthAction::CreateView { view_name }
        | AuthAction::CreateTempView { view_name }
        | AuthAction::DropView { view_name }
        | AuthAction::DropTempView { view_name } => is_reserved_sql_name(view_name),
        AuthAction::Read {
            table_name,
            column_name,
        }
        | AuthAction::Update {
            table_name,
            column_name,
        } => is_reserved_sql_name(table_name) || is_reserved_sql_name(column_name),
        AuthAction::AlterTable {
            database_name,
            table_name,
        } => is_reserved_sql_name(database_name) || is_reserved_sql_name(table_name),
        AuthAction::CreateVtable {
            table_name,
            module_name: _,
        }
        | AuthAction::DropVtable {
            table_name,
            module_name: _,
        } => is_reserved_sql_name(table_name),
        AuthAction::Reindex { index_name } => is_reserved_sql_name(index_name),
        _ => false,
    } || context.database_name.is_some_and(is_reserved_sql_name)
        || context.accessor.is_some_and(is_reserved_sql_name);

    if reserved {
        Authorization::Deny
    } else {
        Authorization::Allow
    }
}

fn without_sql_authorizer<T>(connection: &Connection, callback: impl FnOnce() -> T) -> T {
    use rusqlite::hooks::{AuthContext, Authorization};

    connection.authorizer(None::<fn(AuthContext<'_>) -> Authorization>);
    let result = callback();
    connection.authorizer(Some(authorize_sql));
    result
}

fn without_sql_authorizer_mut<T>(
    connection: &mut Connection,
    callback: impl FnOnce(&mut Connection) -> T,
) -> T {
    use rusqlite::hooks::{AuthContext, Authorization};

    connection.authorizer(None::<fn(AuthContext<'_>) -> Authorization>);
    let result = callback(connection);
    connection.authorizer(Some(authorize_sql));
    result
}

fn refuse_internal_writes(connection: &Connection, on: bool) -> rusqlite::Result<()> { // SHIELD
    use rusqlite::config::DbConfig::SQLITE_DBCONFIG_DEFENSIVE; // SHIELD

    connection.set_db_config(SQLITE_DBCONFIG_DEFENSIVE, on)?; // SHIELD
    Ok(()) // SHIELD
}

fn register_vec0_extension(connection: &Connection) -> anyhow::Result<()> {
    type ExtensionInit = unsafe extern "C" fn(
        *mut rusqlite::ffi::sqlite3,
        *mut *mut std::os::raw::c_char,
        *const rusqlite::ffi::sqlite3_api_routines,
    ) -> std::os::raw::c_int;

    let initialize = unsafe {
        std::mem::transmute::<*const (), ExtensionInit>(sqlite_vec::sqlite3_vec_init as *const ())
    };
    let mut error = std::ptr::null_mut();
    let result = unsafe {
        initialize(
            connection.handle(),
            &mut error,
            std::ptr::null::<rusqlite::ffi::sqlite3_api_routines>(),
        )
    };
    if result == rusqlite::ffi::SQLITE_OK {
        return Ok(());
    }

    let message = if error.is_null() {
        format!("SQLite error {result}")
    } else {
        let message = unsafe { std::ffi::CStr::from_ptr(error) }
            .to_string_lossy()
            .into_owned();
        unsafe { rusqlite::ffi::sqlite3_free(error.cast()) };
        message
    };
    anyhow::bail!("sqlite-vec initialization failed: {message}")
}

pub(crate) fn open_at_epoch(
    scope: &str,
    path: &str,
    epoch: u64,
    replicated_wake: bool,
    vfs: Option<&str>,
    sqlite_vec: bool,
) -> anyhow::Result<()> {
    anyhow::ensure!(epoch > 0, "a cell activation epoch must be positive");
    let connection = match vfs {
        Some(vfs) => {
            Connection::open_with_flags_and_vfs(path, rusqlite::OpenFlags::default(), vfs)?
        }
        None => Connection::open(path)?,
    };
    finish_open(
        scope,
        connection,
        epoch,
        replicated_wake,
        sqlite_vec,
        StorageBacking::File {
            path: path.to_string(),
            root_scope: scope.to_string(),
            facet_path: Vec::new(),
        },
    )
}

fn finish_open(
    scope: &str,
    c: Connection,
    epoch: u64,
    replicated_wake: bool,
    sqlite_vec: bool,
    backing: StorageBacking,
) -> anyhow::Result<()> {
    let result = unsafe {
        rusqlite::ffi::sqlite3_db_config(
            c.handle(),
            rusqlite::ffi::SQLITE_DBCONFIG_LOOKASIDE,
            std::ptr::null_mut::<std::ffi::c_void>(),
            0,
            0,
        )
    };
    anyhow::ensure!(
        result == rusqlite::ffi::SQLITE_OK,
        "failed to disable SQLite lookaside"
    );
    if sqlite_vec {
        register_vec0_extension(&c)?;
    }
    schema(&c)?;
    unsafe {
        let database = c.handle();
        for (category, limit) in [
            (rusqlite::ffi::SQLITE_LIMIT_LENGTH, 2_200_000),
            (rusqlite::ffi::SQLITE_LIMIT_SQL_LENGTH, 100_000),
            (rusqlite::ffi::SQLITE_LIMIT_COLUMN, 100),
            (rusqlite::ffi::SQLITE_LIMIT_EXPR_DEPTH, 100),
            (rusqlite::ffi::SQLITE_LIMIT_COMPOUND_SELECT, 5),
            (rusqlite::ffi::SQLITE_LIMIT_VDBE_OP, 25_000),
            (rusqlite::ffi::SQLITE_LIMIT_FUNCTION_ARG, 127),
            (rusqlite::ffi::SQLITE_LIMIT_ATTACHED, 0),
            (rusqlite::ffi::SQLITE_LIMIT_LIKE_PATTERN_LENGTH, 50),
            (rusqlite::ffi::SQLITE_LIMIT_VARIABLE_NUMBER, 100),
            (rusqlite::ffi::SQLITE_LIMIT_TRIGGER_DEPTH, 10),
            (rusqlite::ffi::SQLITE_LIMIT_WORKER_THREADS, 0),
        ] {
            rusqlite::ffi::sqlite3_limit(database, category, limit);
        }
    }
    refuse_internal_writes(&c, true)?; // SHIELD
    c.authorizer(Some(authorize_sql));
    crate::js::turn_watch::watch_statements(&c); // SHIELD
    c.set_prepared_statement_cache_capacity(64);
    close_sync_list_cursors(scope);
    close_sql_cursors(scope);
    close_sql_statement_cache(scope);
    sql_critical_errors(|errors| errors.borrow_mut().remove(scope));
    let committed = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(true)); // SHIELD
    let commit = committed.clone(); // SHIELD
    c.commit_hook(Some(move || { // SHIELD
        commit.store(true, std::sync::atomic::Ordering::Relaxed); // SHIELD
        false // SHIELD
    })); // SHIELD
    dbs(|d| {
        d.borrow_mut().insert(
            scope.to_string(),
            OpenCell {
                connection: c,
                epoch,
                replicated_wake,
                backing,
                position: SavePosition::default(), // SHIELD
                committed, // SHIELD
                published_position: None,
                synchronous: (0, 0), // SHIELD
            },
        )
    });
    Ok(())
}

pub(crate) fn embedded_facets(root: &str) -> Vec<String> {
    dbs(|d| {
        d.borrow()
            .iter()
            .filter(|(_, cell)| {
                matches!(&cell.backing, StorageBacking::Embedded { root_scope, .. }
                    if root_scope == root)
            })
            .map(|(scope, _)| scope.clone())
            .collect()
    })
}

pub fn close(scope: &str) {
    close_sync_list_cursors(scope);
    close_sql_cursors(scope);
    close_sql_statement_cache(scope);
    sql_critical_errors(|errors| errors.borrow_mut().remove(scope));
    dbs(|d| d.borrow_mut().remove(scope));
    active_alarms(|alarms| alarms.borrow_mut().remove(scope));
    alarm_moves(|moves| {
        moves.borrow_mut().remove(scope);
    });
    alarm_dirty(|dirty| {
        dirty.borrow_mut().remove(scope);
    });
    alarm_deferred(|deferred| deferred.remove(scope)); // SHIELD
}

fn with<T>(scope: &str, f: impl FnOnce(&Connection) -> T) -> Option<T> {
    dbs(|d| d.borrow().get(scope).map(|cell| f(&cell.connection)))
}

fn with_open<T>(scope: &str, f: impl FnOnce(&OpenCell) -> T) -> Option<T> { // SHIELD
    dbs(|d| d.borrow().get(scope).map(f)) // SHIELD
}

fn with_mut<T>(scope: &str, f: impl FnOnce(&mut Connection) -> T) -> Option<T> {
    dbs(|d| {
        d.borrow_mut()
            .get_mut(scope)
            .map(|cell| f(&mut cell.connection))
    })
}

pub(crate) fn activation_epoch(scope: &str) -> Option<u64> {
    dbs(|d| d.borrow().get(scope).map(|cell| cell.epoch))
}

pub(crate) fn storage_identity(scope: &str) -> anyhow::Result<Option<StorageIdentity>> {
    let sample = write_position(scope)?;
    let observed = observed_position(scope, sample);
    Ok(dbs(|databases| {
        databases.borrow().get(scope).map(|cell| {
            let (root_path, root_scope, facet_path, root_position, root_observed) =
                match &cell.backing {
                    StorageBacking::File {
                        path,
                        root_scope,
                        facet_path,
                    } => (
                        path.clone(),
                        root_scope.clone(),
                        facet_path.clone(),
                        sample.unwrap_or(0),
                        observed,
                    ),
                    StorageBacking::Embedded {
                        root_path,
                        root_scope,
                        facet_path,
                        root_position,
                        root_observed,
                        ..
                    } => (
                        root_path.clone(),
                        root_scope.clone(),
                        facet_path.clone(),
                        *root_position,
                        *root_observed,
                    ),
                };
            StorageIdentity {
                root_path,
                root_scope,
                facet_path,
                epoch: cell.epoch,
                root_position,
                root_observed,
            }
        })
    }))
}

pub(crate) fn embedded_root_gate(scope: &str) -> Option<RootGate> {
    dbs(|databases| {
        let databases = databases.borrow();
        let cell = databases.get(scope)?;
        let StorageBacking::Embedded {
            stream,
            root_scope,
            root_position,
            root_observed,
            ..
        } = &cell.backing
        else {
            return None;
        };
        Some(RootGate {
            cell: root_scope.clone(),
            stream: stream.clone(),
            epoch: cell.epoch,
            position: *root_position,
            observed: *root_observed,
        })
    })
}

pub(crate) fn facet_opening(scope: &str) -> Option<u64> {
    dbs(|databases| match &databases.borrow().get(scope)?.backing {
        StorageBacking::Embedded { opening, .. } => Some(*opening),
        StorageBacking::File { .. } => None,
    })
}

pub(crate) fn embedded_facets_below(root: &str, facet_path: &[String]) -> Vec<String> {
    dbs(|databases| {
        let databases = databases.borrow();
        let mut below: Vec<(usize, String)> = databases
            .iter()
            .filter_map(|(scope, cell)| match &cell.backing {
                StorageBacking::Embedded {
                    root_scope,
                    facet_path: path,
                    ..
                } if root_scope == root
                    && path.len() > facet_path.len()
                    && path.starts_with(facet_path) =>
                {
                    Some((path.len(), scope.clone()))
                }
                _ => None,
            })
            .collect();
        below.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(&b.1)));
        below.into_iter().map(|(_, scope)| scope).collect()
    })
}

pub(crate) fn refresh_embedded_root(scope: &str, parent: &StorageIdentity) {
    dbs(|databases| {
        let mut databases = databases.borrow_mut();
        let Some(cell) = databases.get_mut(scope) else {
            return;
        };
        if cell.epoch != parent.epoch {
            return;
        }
        if let StorageBacking::Embedded {
            root_position,
            root_observed,
            ..
        } = &mut cell.backing
        {
            *root_position = parent.root_position;
            *root_observed = parent.root_observed;
        }
    });
}

fn owned_sqlite_data(bytes: &[u8]) -> anyhow::Result<rusqlite::serialize::OwnedData> {
    let pointer = unsafe { rusqlite::ffi::sqlite3_malloc64(bytes.len() as u64) }.cast::<u8>();
    let pointer = std::ptr::NonNull::new(pointer)
        .ok_or_else(|| anyhow::anyhow!("allocate an embedded facet database"))?;
    unsafe {
        std::ptr::copy_nonoverlapping(bytes.as_ptr(), pointer.as_ptr(), bytes.len());
        Ok(rusqlite::serialize::OwnedData::from_raw_nonnull(
            pointer,
            bytes.len(),
        ))
    }
}

pub(crate) fn open_embedded(
    scope: &str,
    parent: &StorageIdentity,
    name: &str,
    path: &std::path::Path,
    restored: bool,
    sqlite_vec: bool,
) -> anyhow::Result<()> {
    anyhow::ensure!(parent.facet_path.len() < 3, "Facet nesting depth limit exceeded. The maximum depth including the root Durable Object is 4.");
    let mut facet_path = parent.facet_path.clone();
    facet_path.push(name.to_string());
    let stream = crate::engine_api::facet_cell(&parent.root_scope, &facet_path);
    let mut connection = Connection::open(path)?;
    let empty = connection.query_row("PRAGMA page_count", [], |row| row.get::<_, u64>(0))? == 0;
    if !restored && empty {
        let legacy = serde_json::to_string(&facet_path)?;
        let root = Connection::open(&parent.root_path)?;
        let image = root
            .query_row(
                "SELECT image FROM _cf_FACETS WHERE scope=?1 AND path=?2",
                rusqlite::params![parent.root_scope, legacy],
                |row| row.get::<_, Vec<u8>>(0),
            )
            .optional()?;
        if let Some(image) = image {
            let mut source = Connection::open_in_memory()?;
            source.deserialize(
                rusqlite::DatabaseName::Main,
                owned_sqlite_data(&image)?,
                true,
            )?;
            rusqlite::backup::Backup::new(&source, &mut connection)?
                .run_to_completion(i32::MAX, std::time::Duration::ZERO, None)
                .context("import the facet's legacy image")?;
        }
    }
    schema(&connection)?;
    let transaction = connection.unchecked_transaction()?;
    for table in ["_cf_KV", "_cf_ALARM", "_cf_METADATA"] {
        transaction.execute(&format!("UPDATE {table} SET scope=?1"), [scope])?;
    }
    transaction.commit()?;
    finish_open(
        scope,
        connection,
        parent.epoch,
        false,
        sqlite_vec,
        StorageBacking::Embedded {
            stream,
            opening: NEXT_FACET_OPENING.fetch_add(1, Ordering::Relaxed),
            root_path: parent.root_path.clone(),
            root_scope: parent.root_scope.clone(),
            facet_path,
            root_position: parent.root_position,
            root_observed: parent.root_observed,
        },
    )
}

pub(crate) fn delete_legacy_facet(parent: &StorageIdentity, name: &str) -> anyhow::Result<()> {
    let mut facet_path = parent.facet_path.clone();
    facet_path.push(name.to_string());
    let mut root = Connection::open(&parent.root_path)?;
    let paths = {
        let mut statement = root.prepare("SELECT path FROM _cf_FACETS WHERE scope=?1")?;
        let rows = statement.query_map([&parent.root_scope], |row| row.get::<_, String>(0))?;
        rows.collect::<rusqlite::Result<Vec<_>>>()?
    };
    let transaction = root.transaction()?;
    for path in paths {
        let candidate: Vec<String> = serde_json::from_str(&path)?;
        if candidate.starts_with(&facet_path) {
            transaction.execute(
                "DELETE FROM _cf_FACETS WHERE scope=?1 AND path=?2",
                rusqlite::params![parent.root_scope, path],
            )?;
        }
    }
    transaction.commit()?;
    Ok(())
}

static NEXT_BATCH_SAVEPOINT: AtomicU64 = AtomicU64::new(1);
static NEXT_FACET_OPENING: AtomicU64 = AtomicU64::new(1);
static NEXT_SYNC_LIST_CURSOR: AtomicU64 = AtomicU64::new(1);
static NEXT_SQL_CURSOR: AtomicU64 = AtomicU64::new(1);

fn with_batch_savepoint<T>(
    connection: &Connection,
    callback: impl FnOnce(&Connection) -> anyhow::Result<T>,
) -> anyhow::Result<T> {
    without_sql_authorizer(connection, || {
        let sequence = NEXT_BATCH_SAVEPOINT.fetch_add(1, Ordering::Relaxed);
        let name = format!("cells_batch_{sequence}");
        connection.execute_batch(&format!("SAVEPOINT {name};"))?;
        match callback(connection) {
            Ok(value) => {
                connection.execute_batch(&format!("RELEASE {name};"))?;
                Ok(value)
            }
            Err(error) => {
                let _ = connection.execute_batch(&format!("ROLLBACK TO {name}; RELEASE {name};"));
                Err(error)
            }
        }
    })
}

pub(crate) fn json_to_sql(v: &serde_json::Value) -> rusqlite::types::Value {
    use rusqlite::types::Value;
    match v {
        serde_json::Value::Null => Value::Null,
        serde_json::Value::Bool(b) => Value::Integer(*b as i64),
        serde_json::Value::Number(n) if n.is_i64() => Value::Integer(n.as_i64().unwrap()),
        serde_json::Value::Number(n) => Value::Real(n.as_f64().unwrap_or(0.0)),
        serde_json::Value::String(s) => Value::Text(s.clone()),
        serde_json::Value::Object(o) if o.contains_key("__cellobjects_bytes") => {
            let bytes = o
                .get("__cellobjects_bytes")
                .and_then(|v| v.as_array())
                .map(|values| {
                    values
                        .iter()
                        .filter_map(|v| v.as_u64().map(|n| n as u8))
                        .collect()
                })
                .unwrap_or_default();
            Value::Blob(bytes)
        }
        _ => Value::Null,
    }
}

fn sql_text(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

fn vref_to_json(v: rusqlite::types::ValueRef) -> serde_json::Value {
    use rusqlite::types::ValueRef;
    match v {
        ValueRef::Null => serde_json::Value::Null,
        ValueRef::Integer(i) => serde_json::json!(i),
        ValueRef::Real(f) => serde_json::json!(f),
        ValueRef::Text(bytes) => serde_json::Value::String(sql_text(bytes)),
        ValueRef::Blob(b) => serde_json::json!({ "__cellobjects_bytes": b }),
    }
}

fn has_uncommitted_write(connection: &Connection) -> bool {
    unsafe {
        rusqlite::ffi::sqlite3_txn_state(connection.handle(), c"main".as_ptr())
            == rusqlite::ffi::SQLITE_TXN_WRITE
    }
}

pub fn write_position(scope: &str) -> anyhow::Result<Option<u64>> {
    with_open(scope, |cell| { // SHIELD
        cell.ensure_whole(scope)?; // SHIELD
        ensure_no_unfinished_write_cursor(&cell.connection)?;
        Ok(cell.position()) // SHIELD
    }) // SHIELD
    .transpose()
}

pub fn closing_position(scope: &str) -> Option<u64> { // SHIELD
    with_open(scope, OpenCell::position) // SHIELD
} // SHIELD

impl OpenCell { // SHIELD
    fn position(&self) -> u64 { // SHIELD
        crate::js::turn_watch::uninterrupted(|| self.position.now(&self.connection)) // SHIELD
    } // SHIELD
} // SHIELD

pub(crate) fn proof_asked(scope: &str) { // SHIELD
    with_open(scope, |cell| cell.position.proof_asked()); // SHIELD
} // SHIELD

pub(crate) fn proof_dropped(scope: &str) { // SHIELD
    with_open(scope, |cell| { // SHIELD
        cell.position.proof_dropped(); // SHIELD
        cell.committed.store(true, std::sync::atomic::Ordering::Relaxed); // SHIELD
    }); // SHIELD
} // SHIELD

pub(crate) struct UnaskedSave { // SHIELD
    pub cell: String,
    pub epoch: u64,
    pub position: u64,
}

pub(crate) fn take_unasked_saves() -> Vec<UnaskedSave> { // SHIELD
    let unasked = |(scope, cell): (&String, &OpenCell)| { // SHIELD
        cell.published_position?; // SHIELD
        if !matches!(cell.backing, StorageBacking::File { .. }) { // SHIELD
            return None; // SHIELD
        } // SHIELD
        if !cell.committed.swap(false, std::sync::atomic::Ordering::Relaxed) { // SHIELD
            return None; // SHIELD
        } // SHIELD
        Some(UnaskedSave { // SHIELD
            cell: scope.clone(), // SHIELD
            epoch: cell.epoch,
            position: cell.position.unasked(&cell.connection)?, // SHIELD
        }) // SHIELD
    }; // SHIELD
    dbs(|cells| cells.borrow().iter().filter_map(unasked).collect()) // SHIELD
}

fn ensure_no_unfinished_write_cursor(connection: &Connection) -> anyhow::Result<()> {
    anyhow::ensure!(
        !connection.is_autocommit() || !has_uncommitted_write(connection),
        "cannot publish storage with an unfinished SQL write cursor; \
         consume its rows before output or storage.sync()"
    );
    Ok(())
}

pub fn event_start_position(scope: &str) -> Option<u64> {
    let position = with_open(scope, OpenCell::position)?; // SHIELD
    dbs(|d| {
        if let Some(cell) = d.borrow_mut().get_mut(scope) {
            if cell.published_position.is_none() { // SHIELD
                cell.published_position = Some(position); // SHIELD
                cell.position.proof_asked(); // SHIELD
            } // SHIELD
        }
    });
    Some(position)
}

pub fn observed_position(scope: &str, sample: Option<u64>) -> Option<u64> {
    let position = sample?;
    let published = dbs(|d| {
        d.borrow()
            .get(scope)
            .and_then(|cell| cell.published_position)
    });
    match published {
        Some(published) if position <= published => None,
        _ => Some(position),
    }
}

pub struct SyncSample {
    pub in_transaction: bool,
    pub position: u64,
    pub epoch: u64,
}

pub fn sync_sample(scope: &str) -> anyhow::Result<Option<SyncSample>> {
    dbs(|d| {
        d.borrow()
            .get(scope)
            .map(|cell| {
                cell.ensure_whole(scope)?; // SHIELD
                ensure_no_unfinished_write_cursor(&cell.connection)?;
                Ok(SyncSample {
                    in_transaction: !cell.connection.is_autocommit(),
                    position: cell.position(), // SHIELD
                    epoch: cell.epoch,
                })
            })
            .transpose()
    })
}

unsafe fn total_changes_for_handle(database: *mut rusqlite::ffi::sqlite3) -> u64 {
    rusqlite::ffi::sqlite3_total_changes64(database) as u64
}

pub enum StoredValue {
    LegacyJson(String),
    V8(Vec<u8>),
}

fn stored_value(value: rusqlite::types::ValueRef<'_>) -> StoredValue {
    match value {
        rusqlite::types::ValueRef::Blob(bytes) => StoredValue::V8(bytes.to_vec()),
        rusqlite::types::ValueRef::Text(bytes) => {
            StoredValue::LegacyJson(String::from_utf8_lossy(bytes).into_owned())
        }
        value => StoredValue::LegacyJson(vref_to_json(value).to_string()),
    }
}

pub fn sql_ingest(scope: &str, input: &str) -> Result<(String, u64, u64), String> {
    require_sql_healthy(scope)?;
    let sql = CString::new(input).map_err(|error| error.to_string())?;
    let result = with(scope, |connection| -> anyhow::Result<_> {
        as_user_sql(|| {
            unsafe {
                let database = connection.handle();
                let started_in_transaction = rusqlite::ffi::sqlite3_get_autocommit(database) == 0;
                let start = sql.as_ptr();
                let mut source = start;
                let changes_before = total_changes_for_handle(database);
                let mut statement_count = 0_u64;

                loop {
                    let offset = source.offset_from(start) as usize;
                    let remainder = input
                        .get(offset..)
                        .ok_or_else(|| anyhow::anyhow!("SQLite returned an invalid SQL tail"))?;
                    let mut statement = std::ptr::null_mut();
                    let mut tail = std::ptr::null();
                    let prepare = rusqlite::ffi::sqlite3_prepare_v2(
                        database,
                        source,
                        -1,
                        &mut statement,
                        &mut tail,
                    );
                    if prepare != rusqlite::ffi::SQLITE_OK {
                        if !statement.is_null() {
                            rusqlite::ffi::sqlite3_finalize(statement);
                        }
                        if rusqlite::ffi::sqlite3_complete(source) == 0 {
                            return Ok((
                                remainder.to_string(),
                                total_changes_for_handle(database).saturating_sub(changes_before),
                                statement_count,
                            ));
                        }
                        return Err(sqlite_operation_failure(
                            scope,
                            database,
                            started_in_transaction,
                            prepare,
                            "prepare ingested SQL",
                        ));
                    }
                    if statement.is_null() {
                        return Ok((
                            remainder.to_string(),
                            total_changes_for_handle(database).saturating_sub(changes_before),
                            statement_count,
                        ));
                    }
                    if tail.is_null() || tail < source {
                        rusqlite::ffi::sqlite3_finalize(statement);
                        return Err(anyhow::anyhow!("SQLite returned an invalid SQL tail"));
                    }

                    let consumed_length = tail.offset_from(source) as usize;
                    let consumed = CString::new(std::slice::from_raw_parts(
                        source.cast::<u8>(),
                        consumed_length,
                    ))?;
                    if rusqlite::ffi::sqlite3_complete(consumed.as_ptr()) == 0 {
                        rusqlite::ffi::sqlite3_finalize(statement);
                        return Ok((
                            remainder.to_string(),
                            total_changes_for_handle(database).saturating_sub(changes_before),
                            statement_count,
                        ));
                    }

                    loop {
                        let step = rusqlite::ffi::sqlite3_step(statement);
                        match step {
                            rusqlite::ffi::SQLITE_ROW => {}
                            rusqlite::ffi::SQLITE_DONE => break,
                            _ => {
                                let error = sqlite_operation_failure(
                                    scope,
                                    database,
                                    started_in_transaction,
                                    step,
                                    "step ingested SQL",
                                );
                                rusqlite::ffi::sqlite3_finalize(statement);
                                return Err(error);
                            }
                        }
                    }
                    rusqlite::ffi::sqlite3_finalize(statement);
                    statement_count += 1;
                    source = tail;
                }
            }
        })
    });
    result
        .unwrap_or_else(|| Err(anyhow::anyhow!("no db for {scope}")))
        .map_err(|error| error.to_string())
}

unsafe fn sql_cursor_columns(statement: *mut rusqlite::ffi::sqlite3_stmt) -> Vec<String> {
    let count = rusqlite::ffi::sqlite3_column_count(statement);
    (0..count)
        .map(|index| {
            let name = rusqlite::ffi::sqlite3_column_name(statement, index);
            if name.is_null() {
                String::new()
            } else {
                CStr::from_ptr(name).to_string_lossy().into_owned()
            }
        })
        .collect()
}

#[derive(Debug, Clone, PartialEq)]
pub enum SqlValue {
    Null,
    Integer(i64),
    Real(f64),
    Text(String),
    Blob(Vec<u8>),
}

unsafe fn sql_cursor_row(statement: *mut rusqlite::ffi::sqlite3_stmt) -> Vec<SqlValue> {
    let count = rusqlite::ffi::sqlite3_column_count(statement);
    (0..count)
        .map(
            |index| match rusqlite::ffi::sqlite3_column_type(statement, index) {
                rusqlite::ffi::SQLITE_INTEGER => {
                    SqlValue::Integer(rusqlite::ffi::sqlite3_column_int64(statement, index))
                }
                rusqlite::ffi::SQLITE_FLOAT => {
                    SqlValue::Real(rusqlite::ffi::sqlite3_column_double(statement, index))
                }
                rusqlite::ffi::SQLITE_TEXT => {
                    let length = rusqlite::ffi::sqlite3_column_bytes(statement, index) as usize;
                    let pointer = rusqlite::ffi::sqlite3_column_text(statement, index);
                    let bytes = if length == 0 {
                        &[][..]
                    } else {
                        std::slice::from_raw_parts(pointer, length)
                    };
                    SqlValue::Text(sql_text(bytes))
                }
                rusqlite::ffi::SQLITE_BLOB => {
                    let length = rusqlite::ffi::sqlite3_column_bytes(statement, index) as usize;
                    let pointer: *const u8 =
                        rusqlite::ffi::sqlite3_column_blob(statement, index).cast();
                    let bytes = if length == 0 {
                        Vec::new()
                    } else {
                        std::slice::from_raw_parts(pointer, length).to_vec()
                    };
                    SqlValue::Blob(bytes)
                }
                _ => SqlValue::Null,
            },
        )
        .collect()
}

enum SqlStatementCacheLookup {
    Miss,
    Busy,
    Hit {
        statement: *mut rusqlite::ffi::sqlite3_stmt,
        reused: bool,
        query: Arc<str>,
    },
}

fn take_cached_sql_statement(scope: &str, query: &str) -> SqlStatementCacheLookup {
    sql_statement_caches(|caches| {
        let mut caches = caches.borrow_mut();
        let Some(cache) = caches.get_mut(scope) else {
            return SqlStatementCacheLookup::Miss;
        };
        cache.clock = cache.clock.wrapping_add(1);
        let clock = cache.clock;
        let Some(cache_query) = cache
            .entries
            .get_key_value(query)
            .map(|(query, _)| Arc::clone(query))
        else {
            return SqlStatementCacheLookup::Miss;
        };
        let entry = cache
            .entries
            .get_mut(query)
            .expect("cache key disappeared during lookup");
        entry.last_used = clock;
        if entry.statement.is_null() {
            return SqlStatementCacheLookup::Busy;
        }
        let statement = std::mem::replace(&mut entry.statement, std::ptr::null_mut());
        let reused = entry.use_count > 0;
        entry.use_count = entry.use_count.saturating_add(1);
        SqlStatementCacheLookup::Hit {
            statement,
            reused,
            query: cache_query,
        }
    })
}

fn cached_sql_statement_size(query: &str, statement: *mut rusqlite::ffi::sqlite3_stmt) -> usize {
    let used = unsafe {
        rusqlite::ffi::sqlite3_stmt_status(statement, rusqlite::ffi::SQLITE_STMTSTATUS_MEMUSED, 0)
    };
    query.len().saturating_add(used.max(0) as usize)
}

fn evict_cached_sql_statements(caches: &mut HashMap<String, SqlStatementCache>, scope: &str) {
    let Some(cache) = caches.get_mut(scope) else {
        return;
    };
    while cache.total_size > SQL_STATEMENT_CACHE_MAX_SIZE {
        let Some(lru) = cache
            .entries
            .iter()
            .min_by_key(|(_, entry)| entry.last_used)
            .map(|(query, _)| Arc::clone(query))
        else {
            break;
        };
        if let Some(removed) = cache.entries.remove(&lru) {
            cache.total_size = cache.total_size.saturating_sub(removed.size);
        }
    }
    if cache.entries.is_empty() {
        caches.remove(scope);
    }
}

fn register_cached_sql_statement(
    scope: &str,
    query: &str,
    statement: *mut rusqlite::ffi::sqlite3_stmt,
) -> Option<Arc<str>> {
    let size = cached_sql_statement_size(query, statement);
    if size > SQL_STATEMENT_CACHE_MAX_SIZE {
        return None;
    }
    sql_statement_caches(|caches| {
        let mut caches = caches.borrow_mut();
        let cache = caches.entry(scope.to_string()).or_default();
        cache.clock = cache.clock.wrapping_add(1);
        let clock = cache.clock;
        let cache_query: Arc<str> = Arc::from(query);
        cache.total_size = cache.total_size.saturating_add(size);
        if let Some(replaced) = cache.entries.insert(
            Arc::clone(&cache_query),
            CachedSqlStatement {
                statement: std::ptr::null_mut(),
                use_count: 1,
                size,
                last_used: clock,
            },
        ) {
            cache.total_size = cache.total_size.saturating_sub(replaced.size);
        }

        evict_cached_sql_statements(&mut caches, scope);
        caches
            .get(scope)
            .is_some_and(|cache| cache.entries.contains_key(query))
            .then_some(cache_query)
    })
}

fn discard_cached_sql_statement(scope: &str, query: &str) {
    sql_statement_caches(|caches| {
        let mut caches = caches.borrow_mut();
        let Some(cache) = caches.get_mut(scope) else {
            return;
        };
        if let Some(removed) = cache.entries.remove(query) {
            cache.total_size = cache.total_size.saturating_sub(removed.size);
        }
        if cache.entries.is_empty() {
            caches.remove(scope);
        }
    });
}

fn recycle_sql_statement(scope: &str, query: &str, statement: *mut rusqlite::ffi::sqlite3_stmt) {
    let reusable = unsafe {
        rusqlite::ffi::sqlite3_reset(statement) == rusqlite::ffi::SQLITE_OK
            && rusqlite::ffi::sqlite3_clear_bindings(statement) == rusqlite::ffi::SQLITE_OK
    };
    let mut retained = false;
    if reusable {
        sql_statement_caches(|caches| {
            let mut caches = caches.borrow_mut();
            let Some(cache) = caches.get_mut(scope) else {
                return;
            };
            let Some(entry) = cache.entries.get_mut(query) else {
                return;
            };
            if !entry.statement.is_null() {
                return;
            }
            let size = cached_sql_statement_size(query, statement);
            if size > SQL_STATEMENT_CACHE_MAX_SIZE {
                if let Some(removed) = cache.entries.remove(query) {
                    cache.total_size = cache.total_size.saturating_sub(removed.size);
                }
                if cache.entries.is_empty() {
                    caches.remove(scope);
                }
                return;
            }
            entry.statement = statement;
            let previous = std::mem::replace(&mut entry.size, size);
            retained = true;
            cache.total_size = cache
                .total_size
                .saturating_sub(previous)
                .saturating_add(size);
            evict_cached_sql_statements(&mut caches, scope);
        });
    }
    if !retained {
        if !reusable {
            discard_cached_sql_statement(scope, query);
        }
        unsafe {
            rusqlite::ffi::sqlite3_finalize(statement);
        }
    }
}

fn close_sql_statement_cache(scope: &str) {
    sql_statement_caches(|caches| {
        caches.borrow_mut().remove(scope);
    });
}

fn discard_in_use_sql_statement(
    scope: &str,
    cache_query: Option<&str>,
    statement: *mut rusqlite::ffi::sqlite3_stmt,
) {
    if let Some(query) = cache_query {
        discard_cached_sql_statement(scope, query);
    }
    if !statement.is_null() {
        unsafe {
            rusqlite::ffi::sqlite3_finalize(statement);
        }
    }
}

type SqlCursorStart = (u64, Vec<String>, Option<Vec<SqlValue>>, u64, bool);

#[derive(Clone, Copy, Default)]
pub(crate) struct SqlOperationStats { // SHIELD
    pub calls: u64, // SHIELD
    pub elapsed: std::time::Duration, // SHIELD
}

#[derive(Clone, Copy, Default)]
pub(crate) struct TurnSqlStats { // SHIELD
    pub cursor_start: SqlOperationStats, // SHIELD
    pub cursor_next: SqlOperationStats, // SHIELD
    pub transaction: SqlOperationStats, // SHIELD
}

#[derive(Clone, Copy)]
enum SqlOperation { // SHIELD
    CursorStart, // SHIELD
    CursorNext, // SHIELD
    TransactionControl, // SHIELD
} // SHIELD

thread_local! {
    static TURN_SQL: std::cell::Cell<Option<TurnSqlStats>> = const { std::cell::Cell::new(None) }; // SHIELD
}

pub(crate) struct TurnSqlProbe(Option<TurnSqlStats>); // SHIELD

pub(crate) fn traced_turn_sql_us() -> Option<u64> { // SHIELD
    TURN_SQL.get().map(|s| { // SHIELD
        (s.cursor_start.elapsed + s.cursor_next.elapsed + s.transaction.elapsed).as_micros() as u64 // SHIELD
    }) // SHIELD
} // SHIELD

impl TurnSqlProbe { // SHIELD
    pub fn start() -> Self { // SHIELD
        Self(TURN_SQL.replace(Some(TurnSqlStats::default()))) // SHIELD
    } // SHIELD

    pub fn stats(&self) -> TurnSqlStats { // SHIELD
        TURN_SQL.get().unwrap_or_default() // SHIELD
    } // SHIELD
} // SHIELD

impl Drop for TurnSqlProbe { // SHIELD
    fn drop(&mut self) {
        TURN_SQL.set(self.0); // SHIELD
    } // SHIELD
} // SHIELD

struct SqlCallTimer(std::time::Instant, SqlOperation); // SHIELD

impl SqlCallTimer { // SHIELD
    fn start(operation: SqlOperation) -> Option<Self> { // SHIELD
        TURN_SQL.get().map(|_| Self(std::time::Instant::now(), operation)) // SHIELD
    } // SHIELD
} // SHIELD

impl Drop for SqlCallTimer { // SHIELD
    fn drop(&mut self) {
        if let Some(mut stats) = TURN_SQL.get() { // SHIELD
            let elapsed = self.0.elapsed(); // SHIELD
            let (operation, counter) = match self.1 { // SHIELD
                SqlOperation::CursorStart => ("cursor_start", &mut stats.cursor_start), // SHIELD
                SqlOperation::CursorNext => ("cursor_next", &mut stats.cursor_next), // SHIELD
                SqlOperation::TransactionControl => ("transaction_control", &mut stats.transaction), // SHIELD
            }; // SHIELD
            counter.calls += 1; // SHIELD
            counter.elapsed += elapsed; // SHIELD
            TURN_SQL.set(Some(stats)); // SHIELD
            if elapsed >= std::time::Duration::from_millis(10) { // SHIELD
                if let Some(slot) = crate::pool::current_slot() { // SHIELD
                    tracing::info!(target: "cotrace::js", ev = "sql.slow_call", heap = %slot.heap_id, // SHIELD
                        operation, elapsed_us = elapsed.as_micros() as u64); // SHIELD
                } // SHIELD
            } // SHIELD
        } // SHIELD
    } // SHIELD
}

pub(crate) fn sql_cursor_start_values(
    scope: &str,
    query: &str,
    binds: &[rusqlite::types::Value],
) -> Result<SqlCursorStart, String> {
    let _sql_timer = SqlCallTimer::start(SqlOperation::CursorStart); // SHIELD
    require_sql_healthy(scope)?;
    let (cached_statement, cached_query, cache_busy, reused_cached_query) =
        match take_cached_sql_statement(scope, query) {
            SqlStatementCacheLookup::Miss => (std::ptr::null_mut(), None, false, false),
            SqlStatementCacheLookup::Busy => (std::ptr::null_mut(), None, true, false),
            SqlStatementCacheLookup::Hit {
                statement,
                reused,
                query,
            } => (statement, Some(query), false, reused),
        };
    let sql = CString::new(query).map_err(|error| error.to_string())?;
    let result = with(scope, |connection| -> anyhow::Result<_> {
        as_user_sql(|| {
            unsafe {
                let database = connection.handle();
                let started_in_transaction = rusqlite::ffi::sqlite3_get_autocommit(database) == 0;
                let changes_before = total_changes_for_handle(database);
                let start = sql.as_ptr();
                let mut source = start;
                let mut saw_prefix = false;
                loop {
                    let using_cached = source == start && !cached_statement.is_null();
                    let mut cache_query = using_cached
                        .then(|| cached_query.as_ref().expect("cached query key").clone());
                    let mut statement = if using_cached {
                        cached_statement
                    } else {
                        std::ptr::null_mut()
                    };
                    let mut tail = std::ptr::null();
                    if !using_cached {
                        let prepare = rusqlite::ffi::sqlite3_prepare_v2(
                            database,
                            source,
                            -1,
                            &mut statement,
                            &mut tail,
                        );
                        if prepare != rusqlite::ffi::SQLITE_OK {
                            discard_in_use_sql_statement(scope, cache_query.as_deref(), statement);
                            return Err(sqlite_operation_failure(
                                scope,
                                database,
                                started_in_transaction,
                                prepare,
                                "prepare SQL cursor",
                            ));
                        }
                    }
                    if statement.is_null() {
                        return Err(anyhow::anyhow!("SQL code did not contain a statement"));
                    }

                    let has_more = !using_cached
                        && !tail.is_null()
                        && CStr::from_ptr(tail)
                            .to_bytes()
                            .iter()
                            .any(|byte| !byte.is_ascii_whitespace());
                    if has_more {
                        if rusqlite::ffi::sqlite3_bind_parameter_count(statement) != 0 {
                            discard_in_use_sql_statement(scope, None, statement);
                            return Err(anyhow::anyhow!(
                                "Wrong number of parameter bindings for SQL query."
                            ));
                        }
                        loop {
                            let step = rusqlite::ffi::sqlite3_step(statement);
                            match step {
                                rusqlite::ffi::SQLITE_ROW => {}
                                rusqlite::ffi::SQLITE_DONE => break,
                                _ => {
                                    let error = sqlite_operation_failure(
                                        scope,
                                        database,
                                        started_in_transaction,
                                        step,
                                        "step SQL prefix",
                                    );
                                    discard_in_use_sql_statement(scope, None, statement);
                                    return Err(error);
                                }
                            }
                        }
                        rusqlite::ffi::sqlite3_finalize(statement);
                        source = tail;
                        saw_prefix = true;
                        continue;
                    }

                    let expected = rusqlite::ffi::sqlite3_bind_parameter_count(statement) as usize;
                    if expected != binds.len() {
                        discard_in_use_sql_statement(scope, cache_query.as_deref(), statement);
                        return Err(anyhow::anyhow!(
                            "Wrong number of parameter bindings for SQL query."
                        ));
                    }
                    for (offset, value) in binds.iter().enumerate() {
                        if bind_cursor_value(statement, offset as i32 + 1, value).is_err() {
                            let error = sqlite_failure(database, "bind sync KV cursor");
                            discard_in_use_sql_statement(scope, cache_query.as_deref(), statement);
                            return Err(error);
                        }
                    }
                    if cache_query.is_none() && !cache_busy && !saw_prefix {
                        cache_query = register_cached_sql_statement(scope, query, statement);
                    }
                    let step = rusqlite::ffi::sqlite3_step(statement);
                    return match step {
                        rusqlite::ffi::SQLITE_ROW => {
                            let columns = sql_cursor_columns(statement);
                            let row = sql_cursor_row(statement);
                            Ok((
                                database,
                                statement,
                                changes_before,
                                columns,
                                Some(row),
                                0,
                                cache_query,
                            ))
                        }
                        rusqlite::ffi::SQLITE_DONE => {
                            let columns = sql_cursor_columns(statement);
                            let rows_written =
                                total_changes_for_handle(database).saturating_sub(changes_before);
                            Ok((
                                database,
                                statement,
                                changes_before,
                                columns,
                                None,
                                rows_written,
                                cache_query,
                            ))
                        }
                        _ => {
                            let error = sqlite_operation_failure(
                                scope,
                                database,
                                started_in_transaction,
                                step,
                                "step SQL cursor",
                            );
                            discard_in_use_sql_statement(scope, cache_query.as_deref(), statement);
                            Err(error)
                        }
                    };
                }
            }
        })
    })
    .unwrap_or_else(|| Err(anyhow::anyhow!("no db for {scope}")))
    .map_err(|error| error.to_string())?;

    let (database, statement, changes_before, columns, row, rows_written, cache_query) = result;
    if row.is_none() {
        if let Some(query) = cache_query.as_deref() {
            recycle_sql_statement(scope, query, statement);
        } else {
            discard_in_use_sql_statement(scope, None, statement);
        }
        return Ok((0, columns, row, rows_written, reused_cached_query));
    }
    let id = NEXT_SQL_CURSOR.fetch_add(1, Ordering::Relaxed);
    sql_cursors(|cursors| {
        cursors.borrow_mut().insert(
            id,
            SqlCursor {
                scope: scope.to_string(),
                database,
                statement,
                changes_before,
                cache_query,
            },
        );
    });
    Ok((id, columns, row, rows_written, reused_cached_query))
}

pub fn sql_cursor_next(cursor_id: u64) -> Result<(Option<Vec<SqlValue>>, u64), String> {
    let _sql_timer = SqlCallTimer::start(SqlOperation::CursorNext); // SHIELD
    sql_cursors(|cursors| {
        let mut cursors = cursors.borrow_mut();
        let cursor = cursors
            .get_mut(&cursor_id)
            .ok_or_else(|| "SQL cursor is no longer active".to_string())?;
        if let Some(error) = sql_critical_error(&cursor.scope) {
            cursors.remove(&cursor_id);
            return Err(error);
        }
        let started_in_transaction =
            unsafe { rusqlite::ffi::sqlite3_get_autocommit(cursor.database) == 0 };
        let step = unsafe { rusqlite::ffi::sqlite3_step(cursor.statement) };
        match step {
            rusqlite::ffi::SQLITE_ROW => Ok((Some(unsafe { sql_cursor_row(cursor.statement) }), 0)),
            rusqlite::ffi::SQLITE_DONE => {
                let rows_written = unsafe {
                    total_changes_for_handle(cursor.database).saturating_sub(cursor.changes_before)
                };
                cursors.remove(&cursor_id);
                Ok((None, rows_written))
            }
            _ => {
                let error = sqlite_operation_failure(
                    &cursor.scope,
                    cursor.database,
                    started_in_transaction,
                    step,
                    "step SQL cursor",
                )
                .to_string();
                if let Some(query) = cursor.cache_query.take() {
                    discard_cached_sql_statement(&cursor.scope, &query);
                }
                cursors.remove(&cursor_id);
                Err(error)
            }
        }
    })
}

pub fn sql_cursor_close(cursor_id: u64) {
    sql_cursors(|cursors| {
        cursors.borrow_mut().remove(&cursor_id);
    });
}

pub fn sql_database_size(scope: &str) -> Result<u64, String> {
    require_sql_healthy(scope)?;
    with(scope, |connection| {
        without_sql_authorizer(connection, || {
            connection
                .query_row(
                    "SELECT (page_count - freelist_count) * page_size \
                     FROM pragma_page_count(), pragma_freelist_count(), pragma_page_size()",
                    [],
                    |row| row.get::<_, u64>(0),
                )
                .map_err(|error| error.to_string())
        })
    })
    .unwrap_or_else(|| Err(format!("no db for {scope}")))
}

pub const D1_MAX_ROWS: usize = 100_000;

pub const D1_MAX_RESULT_BYTES: usize = 32 * 1024 * 1024;

#[derive(serde::Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case", deny_unknown_fields)]
pub enum D1Request {
    Prepared {
        sql: String,
        #[serde(default)]
        params: Vec<serde_json::Value>,
        #[serde(default)]
        first: bool,
    },
    Batch { statements: Vec<D1PreparedRequest> },
    Exec {
        sql: String,
        #[serde(default)]
        rows: bool,
    },
    Migrate {
        name: String,
        sql: String,
        table: String,
    },
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct D1PreparedRequest {
    sql: String,
    #[serde(default)]
    params: Vec<serde_json::Value>,
}

#[derive(serde::Serialize)]
pub struct D1Meta {
    duration: f64,
    rows_read: u64,
    rows_written: u64,
    last_row_id: i64,
    changes: u64,
    changed_db: bool,
    size_after: u64,
    served_by: &'static str,
    served_by_region: &'static str,
    served_by_primary: bool,
}

#[derive(serde::Serialize)]
pub struct D1Rows {
    pub columns: Vec<String>,
    pub rows: Vec<Vec<serde_json::Value>>,
}

#[derive(serde::Serialize)]
pub struct D1PreparedResult {
    columns: Vec<String>,
    rows: Vec<Vec<serde_json::Value>>,
    meta: D1Meta,
}

#[derive(serde::Serialize)]
#[serde(untagged)]
pub enum D1Response {
    Prepared(D1PreparedResult),
    Batch(Vec<D1PreparedResult>),
    Exec {
        count: u64,
        duration: f64,
        results: Vec<D1Rows>,
    },
    Migrate {
        count: u64,
        duration: f64,
    },
}

pub struct D1Failure {
    pub family: &'static str,
    pub message: String,
}

fn d1_error(message: impl Into<String>) -> D1Failure {
    D1Failure {
        family: "D1_ERROR",
        message: message.into(),
    }
}

fn d1_exec_error(message: impl Into<String>) -> D1Failure {
    D1Failure {
        family: "D1_EXEC_ERROR",
        message: message.into(),
    }
}

const D1_INCOMPLETE: &str =
    "the SQL ends in an incomplete statement, which did not run: terminate \
     the last statement with a semicolon, or close an open quote";

fn d1_bind_value(value: &serde_json::Value) -> Result<rusqlite::types::Value, D1Failure> {
    use rusqlite::types::Value;
    match value {
        serde_json::Value::Null => Ok(Value::Null),
        serde_json::Value::Bool(flag) => Ok(Value::Integer(*flag as i64)),
        serde_json::Value::Number(number) if number.is_i64() => {
            Ok(Value::Integer(number.as_i64().expect("checked i64")))
        }
        serde_json::Value::Number(number) => Ok(Value::Real(number.as_f64().unwrap_or(0.0))),
        serde_json::Value::String(text) => Ok(Value::Text(text.clone())),
        serde_json::Value::Array(items) => {
            let mut bytes = Vec::with_capacity(items.len());
            for item in items {
                match item.as_u64().filter(|byte| *byte < 256) {
                    Some(byte) => bytes.push(byte as u8),
                    None => {
                        return Err(D1Failure {
                            family: "D1_TYPE_ERROR",
                            message: format!(
                                "Type 'object' not supported for value '{item}': an array bind \
                                 must hold bytes 0-255"
                            ),
                        })
                    }
                }
            }
            Ok(Value::Blob(bytes))
        }
        other => Err(D1Failure {
            family: "D1_TYPE_ERROR",
            message: format!("Type 'object' not supported for value '{other}'"),
        }),
    }
}

fn d1_json_string_len(value: &str) -> usize {
    value.chars().fold(2usize, |length, character| {
        let escaped = match character {
            '"' | '\\' | '\u{0008}' | '\t' | '\n' | '\u{000c}' | '\r' => 2,
            '\u{0000}'..='\u{001f}' => 6,
            other => other.len_utf8(),
        };
        length.saturating_add(escaped)
    })
}

unsafe fn d1_row_value(
    statement: *mut rusqlite::ffi::sqlite3_stmt,
    index: i32,
    available: usize,
) -> Result<(serde_json::Value, usize), D1RowValueError> {
    let scalar_bytes = std::mem::size_of::<serde_json::Value>();
    match rusqlite::ffi::sqlite3_column_type(statement, index) {
        rusqlite::ffi::SQLITE_INTEGER => {
            if scalar_bytes > available {
                return Err(D1RowValueError::ResultLimit);
            }
            Ok((
                serde_json::json!(rusqlite::ffi::sqlite3_column_int64(statement, index)),
                scalar_bytes,
            ))
        }
        rusqlite::ffi::SQLITE_FLOAT => {
            if scalar_bytes > available {
                return Err(D1RowValueError::ResultLimit);
            }
            Ok((
                serde_json::json!(rusqlite::ffi::sqlite3_column_double(statement, index)),
                scalar_bytes,
            ))
        }
        rusqlite::ffi::SQLITE_TEXT => {
            let length = rusqlite::ffi::sqlite3_column_bytes(statement, index) as usize;
            let pointer = rusqlite::ffi::sqlite3_column_text(statement, index);
            let bytes = if length == 0 {
                &[][..]
            } else {
                std::slice::from_raw_parts(pointer, length)
            };
            let value = sql_text(bytes);
            let expanded = scalar_bytes.saturating_add(d1_json_string_len(&value));
            if expanded > available {
                return Err(D1RowValueError::ResultLimit);
            }
            Ok((serde_json::Value::String(value), expanded))
        }
        rusqlite::ffi::SQLITE_BLOB => {
            let length = rusqlite::ffi::sqlite3_column_bytes(statement, index) as usize;
            let expanded = length
                .saturating_mul(std::mem::size_of::<serde_json::Value>())
                .saturating_add(scalar_bytes)
                .saturating_add(2);
            if expanded > available {
                return Err(D1RowValueError::ResultLimit);
            }
            let pointer: *const u8 = rusqlite::ffi::sqlite3_column_blob(statement, index).cast();
            let bytes = if length == 0 {
                &[][..]
            } else {
                std::slice::from_raw_parts(pointer, length)
            };
            Ok((
                serde_json::Value::Array(
                    bytes.iter().map(|byte| serde_json::json!(byte)).collect(),
                ),
                expanded,
            ))
        }
        _ => {
            if scalar_bytes > available {
                return Err(D1RowValueError::ResultLimit);
            }
            Ok((serde_json::Value::Null, scalar_bytes))
        }
    }
}

enum D1RowValueError {
    ResultLimit,
}

fn d1_result_limit_error() -> String {
    format!(
        "query result exceeds {} bytes, which is more than one D1 result set can carry across a \
         binding; narrow the query, or iterate inside a Durable Object where the cursor streams",
        D1_MAX_RESULT_BYTES
    )
}

struct D1Stepped {
    rows: Vec<Vec<serde_json::Value>>,
    rows_read: u64,
    over: Option<String>,
}

unsafe fn d1_step_to_done(
    scope: &str,
    database: *mut rusqlite::ffi::sqlite3,
    statement: *mut rusqlite::ffi::sqlite3_stmt,
    started_in_transaction: bool,
    keep: usize,
    budget: &mut usize,
) -> Result<D1Stepped, String> {
    let column_count = rusqlite::ffi::sqlite3_column_count(statement);
    let mut stepped = D1Stepped {
        rows: Vec::new(),
        rows_read: 0,
        over: None,
    };
    loop {
        match rusqlite::ffi::sqlite3_step(statement) {
            rusqlite::ffi::SQLITE_ROW => {
                stepped.rows_read += 1;
                if stepped.over.is_some() || keep == 0 {
                    continue;
                }
                if stepped.rows.len() >= keep {
                    if keep >= D1_MAX_ROWS {
                        stepped.over = Some(format!(
                            "query returned more than {D1_MAX_ROWS} rows, which is more than \
                             one D1 result set can carry across a binding; narrow the query, \
                             or iterate inside a Durable Object where the cursor streams"
                        ));
                    }
                    continue;
                }
                let mut row = Vec::with_capacity(column_count as usize);
                let mut row_bytes = 0usize;
                let mut row_over = false;
                for index in 0..column_count {
                    let available = budget.saturating_sub(row_bytes);
                    let (value, size) = match d1_row_value(statement, index, available) {
                        Ok(value) => value,
                        Err(D1RowValueError::ResultLimit) => {
                            row_over = true;
                            break;
                        }
                    };
                    row_bytes += size;
                    row.push(value);
                }
                if row_over {
                    if stepped.over.is_none() {
                        stepped.over = Some(d1_result_limit_error());
                    }
                    continue;
                }
                let Some(remaining) = budget.checked_sub(row_bytes) else {
                    stepped.over = Some(d1_result_limit_error());
                    continue;
                };
                *budget = remaining;
                stepped.rows.push(row);
            }
            rusqlite::ffi::SQLITE_DONE => return Ok(stepped),
            code => {
                return Err(d1_sqlite_failure(
                    scope,
                    database,
                    started_in_transaction,
                    code,
                ))
            }
        }
    }
}

unsafe fn d1_rows_read(statement: *mut rusqlite::ffi::sqlite3_stmt, emitted: u64) -> u64 {
    let full_scan_steps = rusqlite::ffi::sqlite3_stmt_status(
        statement,
        rusqlite::ffi::SQLITE_STMTSTATUS_FULLSCAN_STEP,
        0,
    ) as u64;
    let scanned = full_scan_steps.saturating_add(u64::from(full_scan_steps > 0));
    emitted.max(scanned)
}

fn d1_schema_version(connection: &Connection) -> i64 {
    without_sql_authorizer(connection, || {
        connection
            .query_row("PRAGMA schema_version", [], |row| row.get(0))
            .unwrap_or(0)
    })
}

fn d1_sqlite_failure(
    scope: &str,
    database: *mut rusqlite::ffi::sqlite3,
    started_in_transaction: bool,
    result_code: i32,
) -> String {
    let _ = sqlite_operation_failure(scope, database, started_in_transaction, result_code, "d1");
    unsafe {
        CStr::from_ptr(rusqlite::ffi::sqlite3_errmsg(database))
            .to_string_lossy()
            .into_owned()
    }
}

unsafe fn d1_tail_has_statement(
    database: *mut rusqlite::ffi::sqlite3,
    tail: *const std::ffi::c_char,
) -> bool {
    if tail.is_null() {
        return false;
    }
    let mut statement = std::ptr::null_mut();
    let prepare =
        rusqlite::ffi::sqlite3_prepare_v2(database, tail, -1, &mut statement, std::ptr::null_mut());
    if !statement.is_null() {
        rusqlite::ffi::sqlite3_finalize(statement);
        return true;
    }
    prepare != rusqlite::ffi::SQLITE_OK
}

unsafe fn d1_run_statements(
    scope: &str,
    connection: &Connection,
    source: &CString,
    input: &str,
    keep_rows: bool,
    failure: fn(String) -> D1Failure,
) -> Result<(u64, Vec<D1Rows>), D1Failure> {
    let database = connection.handle();
    let started_in_transaction = rusqlite::ffi::sqlite3_get_autocommit(database) == 0;
    let mut budget = D1_MAX_RESULT_BYTES;
    let mut source_ptr = source.as_ptr();
    let mut count = 0_u64;
    let mut results = Vec::new();
    loop {
        let mut statement = std::ptr::null_mut();
        let mut tail = std::ptr::null();
        let prepare =
            rusqlite::ffi::sqlite3_prepare_v2(database, source_ptr, -1, &mut statement, &mut tail);
        if prepare != rusqlite::ffi::SQLITE_OK {
            if !statement.is_null() {
                rusqlite::ffi::sqlite3_finalize(statement);
            }
            if rusqlite::ffi::sqlite3_complete(source_ptr) == 0 {
                return Err(failure(D1_INCOMPLETE.to_string()));
            }
            return Err(failure(d1_sqlite_failure(
                scope,
                database,
                started_in_transaction,
                prepare,
            )));
        }
        if statement.is_null() {
            return Ok((count, results));
        }
        let offset = tail.offset_from(source.as_ptr()) as usize;
        if input.get(offset..).is_none() {
            rusqlite::ffi::sqlite3_finalize(statement);
            return Err(failure("SQLite returned an invalid SQL tail".to_string()));
        }
        let columns = sql_cursor_columns(statement);
        let keep = if keep_rows && !columns.is_empty() {
            D1_MAX_ROWS
        } else {
            0
        };
        let stepped = d1_step_to_done(
            scope,
            database,
            statement,
            started_in_transaction,
            keep,
            &mut budget,
        );
        rusqlite::ffi::sqlite3_finalize(statement);
        let stepped = stepped.map_err(&failure)?;
        if let Some(over) = stepped.over {
            return Err(failure(over));
        }
        count += 1;
        if keep > 0 {
            results.push(D1Rows {
                columns,
                rows: stepped.rows,
            });
        }
        source_ptr = tail;
    }
}

unsafe fn d1_run_prepared(
    scope: &str,
    connection: &Connection,
    sql: &str,
    params: &[serde_json::Value],
    keep: usize,
    budget: &mut usize,
    started: std::time::Instant,
) -> Result<D1PreparedResult, D1Failure> {
    let mut binds = Vec::with_capacity(params.len());
    for value in params {
        binds.push(d1_bind_value(value)?);
    }
    let source =
        CString::new(sql).map_err(|error| d1_error(format!("invalid SQL text: {error}")))?;
    let database = connection.handle();
    let started_in_transaction = rusqlite::ffi::sqlite3_get_autocommit(database) == 0;
    let changes_before = total_changes_for_handle(database);
    let schema_before = d1_schema_version(connection);
    let mut statement = std::ptr::null_mut();
    let mut tail = std::ptr::null();
    let prepare =
        rusqlite::ffi::sqlite3_prepare_v2(database, source.as_ptr(), -1, &mut statement, &mut tail);
    if prepare != rusqlite::ffi::SQLITE_OK {
        if !statement.is_null() {
            rusqlite::ffi::sqlite3_finalize(statement);
        }
        return Err(d1_error(d1_sqlite_failure(
            scope,
            database,
            started_in_transaction,
            prepare,
        )));
    }
    if statement.is_null() {
        return Err(d1_error("No SQL statements detected."));
    }
    if d1_tail_has_statement(database, tail) {
        rusqlite::ffi::sqlite3_finalize(statement);
        return Err(d1_error(
            "A prepared SQL statement must contain only one statement.",
        ));
    }
    let expected = rusqlite::ffi::sqlite3_bind_parameter_count(statement) as usize;
    if expected != binds.len() {
        rusqlite::ffi::sqlite3_finalize(statement);
        return Err(d1_error(
            "Wrong number of parameter bindings for SQL query.",
        ));
    }
    for (offset, value) in binds.iter().enumerate() {
        if let Err(code) = bind_cursor_value(statement, offset as i32 + 1, value) {
            let failure = d1_sqlite_failure(scope, database, started_in_transaction, code);
            rusqlite::ffi::sqlite3_finalize(statement);
            return Err(d1_error(failure));
        }
    }
    let readonly = rusqlite::ffi::sqlite3_stmt_readonly(statement) != 0;
    let columns = sql_cursor_columns(statement);
    let stepped = d1_step_to_done(
        scope,
        database,
        statement,
        started_in_transaction,
        keep,
        budget,
    );
    let rows_read = stepped
        .as_ref()
        .ok()
        .map(|stepped| d1_rows_read(statement, stepped.rows_read));
    rusqlite::ffi::sqlite3_finalize(statement);
    let stepped = stepped.map_err(d1_error)?;
    if let Some(over) = stepped.over {
        return Err(d1_error(over));
    }
    let rows_written = total_changes_for_handle(database).saturating_sub(changes_before);
    let (last_row_id, changes) = if readonly {
        (0, 0)
    } else {
        (connection.last_insert_rowid(), connection.changes())
    };
    let changed_db =
        !readonly && (rows_written > 0 || d1_schema_version(connection) != schema_before);
    Ok(D1PreparedResult {
        columns,
        rows: stepped.rows,
        meta: D1Meta {
            duration: started.elapsed().as_secs_f64() * 1000.0,
            rows_read: rows_read.unwrap_or(stepped.rows_read),
            rows_written,
            last_row_id,
            changes,
            changed_db,
            size_after: d1_database_size(connection),
            served_by: "cellobjects",
            served_by_region: "local",
            served_by_primary: true,
        },
    })
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum D1TransactionOperation {
    Begin,
    Commit,
    Rollback,
}

impl D1TransactionOperation {
    fn sql(self) -> &'static str {
        match self {
            Self::Begin => "BEGIN IMMEDIATE",
            Self::Commit => "COMMIT",
            Self::Rollback => "ROLLBACK",
        }
    }
}

fn d1_poison_transaction(scope: &str, error: String) {
    sql_critical_errors(|errors| {
        errors
            .borrow_mut()
            .entry(scope.to_string())
            .or_insert(error);
    });
}

fn d1_rollback_after_commit_failure(scope: &str, connection: &Connection) -> Result<(), String> {
    without_sql_authorizer(connection, || connection.execute_batch("ROLLBACK")).map_err(|error| {
        if let rusqlite::Error::SqliteFailure(sqlite, _) = &error {
            let database = unsafe { connection.handle() };
            d1_critical_transaction_failure(scope, database, sqlite.extended_code)
        } else {
            error.to_string()
        }
    })
}

fn d1_transaction_control(
    scope: &str,
    connection: &Connection,
    operation: D1TransactionOperation,
    failure: fn(String) -> D1Failure,
) -> Result<(), D1Failure> {
    let injected: Option<i32> = None;

    let result = if let Some(result_code) = injected {
        Err((result_code, None))
    } else {
        without_sql_authorizer(connection, || connection.execute_batch(operation.sql())).map_err(
            |error| {
                let code = match &error {
                    rusqlite::Error::SqliteFailure(sqlite, _) => Some(sqlite.extended_code),
                    _ => None,
                };
                (code.unwrap_or(rusqlite::ffi::SQLITE_ERROR), Some(error))
            },
        )
    };

    result.map_err(|(result_code, error)| {
        let message = match error {
            Some(error) if operation == D1TransactionOperation::Begin => error.to_string(),
            Some(error) if !matches!(error, rusqlite::Error::SqliteFailure(_, _)) => {
                error.to_string()
            }
            _ => {
                let database = unsafe { connection.handle() };
                d1_critical_transaction_failure(scope, database, result_code)
            }
        };

        if operation == D1TransactionOperation::Commit && !connection.is_autocommit() {
            if let Err(rollback) = d1_rollback_after_commit_failure(scope, connection) {
                d1_poison_transaction(
                    scope,
                    format!("failed to roll back after COMMIT failure: {rollback}"),
                );
            }
        }

        failure(message)
    })
}

fn d1_critical_transaction_failure(
    scope: &str,
    database: *mut rusqlite::ffi::sqlite3,
    result_code: i32,
) -> String {
    let error =
        sqlite_operation_failure(scope, database, true, result_code, "control D1 transaction")
            .to_string();
    let primary = result_code & 0xff;
    if matches!(
        primary,
        rusqlite::ffi::SQLITE_FULL
            | rusqlite::ffi::SQLITE_IOERR
            | rusqlite::ffi::SQLITE_NOMEM
            | rusqlite::ffi::SQLITE_INTERRUPT
    ) {
        sql_critical_errors(|errors| {
            errors
                .borrow_mut()
                .entry(scope.to_string())
                .or_insert_with(|| error.clone());
        });
    }
    error
}

pub fn d1_run(scope: &str, request: &D1Request) -> Result<D1Response, D1Failure> {
    require_sql_healthy(scope).map_err(d1_error)?;
    let started = std::time::Instant::now();
    match request {
        D1Request::Prepared { sql, params, first } => {
            let keep = if *first { 1 } else { D1_MAX_ROWS };
            with(scope, |connection| {
                as_user_sql(|| {
                    let mut budget = D1_MAX_RESULT_BYTES;
                    unsafe {
                        d1_run_prepared(scope, connection, sql, params, keep, &mut budget, started)
                    }
                    .map(D1Response::Prepared)
                })
            })
            .unwrap_or_else(|| Err(d1_error(format!("no db for {scope}"))))
        }
        D1Request::Batch { statements } => with(scope, |connection| {
            if !connection.is_autocommit() {
                return Err(d1_error("batch cannot start inside an open transaction"));
            }
            d1_transaction_control(scope, connection, D1TransactionOperation::Begin, d1_error)?;
            let ran = as_user_sql(|| {
                let mut results = Vec::with_capacity(statements.len());
                let mut budget = D1_MAX_RESULT_BYTES;
                for statement in statements {
                    let statement_started = std::time::Instant::now();
                    results.push(unsafe {
                        d1_run_prepared(
                            scope,
                            connection,
                            &statement.sql,
                            &statement.params,
                            D1_MAX_ROWS,
                            &mut budget,
                            statement_started,
                        )
                    }?);
                }
                Ok(results)
            });
            match ran {
                Ok(results) => {
                    d1_transaction_control(
                        scope,
                        connection,
                        D1TransactionOperation::Commit,
                        d1_error,
                    )?;
                    Ok(D1Response::Batch(results))
                }
                Err(failure) => {
                    if !connection.is_autocommit() {
                        let _ = d1_transaction_control(
                            scope,
                            connection,
                            D1TransactionOperation::Rollback,
                            d1_error,
                        );
                    }
                    Err(failure)
                }
            }
        })
        .unwrap_or_else(|| Err(d1_error(format!("no db for {scope}")))),
        D1Request::Exec { sql, rows } => {
            let source = CString::new(sql.as_str())
                .map_err(|error| d1_exec_error(format!("invalid SQL text: {error}")))?;
            with(scope, |connection| {
                if !connection.is_autocommit() {
                    return Err(d1_exec_error(
                        "exec cannot start inside an open transaction",
                    ));
                }
                d1_transaction_control(
                    scope,
                    connection,
                    D1TransactionOperation::Begin,
                    d1_exec_error,
                )?;
                let ran = as_user_sql(|| {
                    unsafe {
                        d1_run_statements(scope, connection, &source, sql, *rows, d1_exec_error)
                    }
                });
                match ran {
                    Ok((count, results)) => {
                        d1_transaction_control(
                            scope,
                            connection,
                            D1TransactionOperation::Commit,
                            d1_exec_error,
                        )?;
                        Ok(D1Response::Exec {
                            count,
                            duration: started.elapsed().as_secs_f64() * 1000.0,
                            results,
                        })
                    }
                    Err(failure) => {
                        if !connection.is_autocommit() {
                            let _ = d1_transaction_control(
                                scope,
                                connection,
                                D1TransactionOperation::Rollback,
                                d1_exec_error,
                            );
                        }
                        Err(failure)
                    }
                }
            })
            .unwrap_or_else(|| Err(d1_exec_error(format!("no db for {scope}"))))
        }
        D1Request::Migrate { name, sql, table } => {
            if !d1_plain_identifier(table) {
                return Err(d1_error(format!(
                    "migrations_table {table:?} is not a plain identifier"
                )));
            }
            let source = CString::new(sql.as_str())
                .map_err(|error| d1_error(format!("invalid SQL text: {error}")))?;
            with(scope, |connection| {
                if !connection.is_autocommit() {
                    return Err(d1_error(
                        "a migration cannot start inside an open transaction",
                    ));
                }
                d1_transaction_control(scope, connection, D1TransactionOperation::Begin, d1_error)?;
                let applied = as_user_sql(|| {
                    let (count, _) = unsafe {
                        d1_run_statements(scope, connection, &source, sql, false, d1_error)
                    }?;
                    connection
                        .execute(
                            &format!(
                                "CREATE TABLE IF NOT EXISTS \"{table}\" (\
                                 id INTEGER PRIMARY KEY AUTOINCREMENT, \
                                 name TEXT UNIQUE, \
                                 applied_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP)"
                            ),
                            [],
                        )
                        .map_err(|error| d1_error(error.to_string()))?;
                    connection
                        .execute(
                            &format!("INSERT INTO \"{table}\" (name) VALUES (?)"),
                            [name],
                        )
                        .map_err(|error| d1_error(error.to_string()))?;
                    Ok(count)
                });
                match applied {
                    Ok(count) => {
                        d1_transaction_control(
                            scope,
                            connection,
                            D1TransactionOperation::Commit,
                            d1_error,
                        )?;
                        Ok(D1Response::Migrate {
                            count,
                            duration: started.elapsed().as_secs_f64() * 1000.0,
                        })
                    }
                    Err(failure) => {
                        if !connection.is_autocommit() {
                            let _ = d1_transaction_control(
                                scope,
                                connection,
                                D1TransactionOperation::Rollback,
                                d1_error,
                            );
                        }
                        Err(failure)
                    }
                }
            })
            .unwrap_or_else(|| Err(d1_error(format!("no db for {scope}"))))
        }
    }
}

fn d1_plain_identifier(name: &str) -> bool {
    let mut chars = name.chars();
    chars
        .next()
        .is_some_and(|first| first.is_ascii_alphabetic() || first == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

fn d1_database_size(connection: &Connection) -> u64 {
    without_sql_authorizer(connection, || {
        connection
            .query_row(
                "SELECT (page_count - freelist_count) * page_size \
                 FROM pragma_page_count(), pragma_freelist_count(), pragma_page_size()",
                [],
                |row| row.get::<_, u64>(0),
            )
            .unwrap_or(0)
    })
}

pub fn d1_run_json(scope: &str, request: &str) -> String {
    let response = match serde_json::from_str::<D1Request>(request) {
        Ok(request) => d1_run(scope, &request),
        Err(error) => Err(d1_error(format!("invalid D1 request: {error}"))),
    };
    match response {
        Ok(response) => serde_json::json!({ "ok": response }).to_string(),
        Err(failure) => serde_json::json!({
            "error": { "family": failure.family, "message": failure.message },
        })
        .to_string(),
    }
}

fn lock_warning_due(scope: &str, now_us: u64) -> bool { // SHIELD
    const EVERY_US: u64 = 60_000_000; // SHIELD
    static SAID: std::sync::LazyLock<std::sync::Mutex<HashMap<String, u64>>> = // SHIELD
        std::sync::LazyLock::new(Default::default); // SHIELD
    let mut said = SAID.lock().unwrap_or_else(|poisoned| poisoned.into_inner()); // SHIELD
    if said // SHIELD
        .get(scope) // SHIELD
        .is_some_and(|at| now_us.saturating_sub(*at) < EVERY_US) // SHIELD
    { // SHIELD
        return false;
    }
    if said.len() >= 1024 { // SHIELD
        said.retain(|_, at| now_us.saturating_sub(*at) < EVERY_US); // SHIELD
    } // SHIELD
    said.insert(scope.to_string(), now_us); // SHIELD
    true // SHIELD
}

pub fn transaction_control(
    scope: &str,
    action: &str,
    nested: bool,
    savepoint: &str,
) -> Result<Option<i64>, String> {
    let sql_timer = SqlCallTimer::start(SqlOperation::TransactionControl); // SHIELD
    if let Some(error) = sql_critical_error(scope) {
        let result = match action {
            "rollback" => Ok(None),
            "rollback_explicit" => Err(error),
            "commit" => {
                Err("Cannot commit transaction due to an earlier SQL critical error".to_string())
            }
            _ => Err(error),
        };
        if result.is_ok() && !nested && action == "rollback" {
            publish_alarm_if_transaction_dirty(scope);
        }
        return result;
    }
    if nested
        && savepoint
            .strip_prefix("cells_tx_")
            .is_none_or(|suffix| suffix.parse::<u64>().is_err())
    {
        return Err("invalid storage transaction savepoint".to_string());
    }
    let result = with(scope, |connection| {
        without_sql_authorizer(connection, || {
            let query = match (action, nested) {
                ("start", false) => "BEGIN IMMEDIATE".to_string(),
                ("start", true) => format!("SAVEPOINT {savepoint}"),
                ("commit", false) => "COMMIT".to_string(),
                ("commit", true) => format!("RELEASE {savepoint}"),
                ("rollback", false) => "ROLLBACK".to_string(),
                ("rollback_explicit", false) => "ROLLBACK".to_string(),
                ("rollback", true) => {
                    format!("ROLLBACK TO {savepoint}; RELEASE {savepoint}")
                }
                ("rollback_explicit", true) => {
                    format!("ROLLBACK TO {savepoint}; RELEASE {savepoint}")
                }
                _ => return Err("invalid storage transaction action".to_string()),
            };
            let started = sql_timer.as_ref().map(|_| std::time::Instant::now()); // SHIELD
            let result = connection.execute_batch(&query); // SHIELD
            if let Some(elapsed) = started.map(|t| t.elapsed()) { // SHIELD
                if elapsed >= std::time::Duration::from_millis(10) { // SHIELD
                    if let Some(slot) = crate::pool::current_slot() { // SHIELD
                        tracing::info!(target: "cotrace::js", ev = "sql.transaction.executed", // SHIELD
                            heap = %slot.heap_id, action, nested, ok = result.is_ok(), // SHIELD
                            elapsed_us = elapsed.as_micros() as u64); // SHIELD
                    } // SHIELD
                } // SHIELD
            } // SHIELD
            result.map_err(|error| { // SHIELD
                if let rusqlite::Error::SqliteFailure(failure, _) = &error {
                    if matches!(failure.code, rusqlite::ErrorCode::DatabaseBusy | rusqlite::ErrorCode::DatabaseLocked) // SHIELD
                        && lock_warning_due(scope, crate::asyncrt::mono_us()) // SHIELD
                    { // SHIELD
                        tracing::warn!(target: "cellobjects::storage", ev = "storage.transaction.locked", // SHIELD
                            cell = scope, action, nested, extended_code = failure.extended_code, // SHIELD
                            autocommit = connection.is_autocommit()); // SHIELD
                    } // SHIELD
                } // SHIELD
                if action != "start" {
                    if let rusqlite::Error::SqliteFailure(failure, _) = &error {
                        let database = unsafe { connection.handle() };
                        return sqlite_operation_failure(
                            scope,
                            database,
                            true,
                            failure.extended_code,
                            "control storage transaction",
                        )
                        .to_string();
                    }
                }
                error.to_string()
            })
        })
    })
    .unwrap_or_else(|| Err(format!("no db for {scope}")));
    let result = result.map(|()| None);
    if result.is_ok() && !nested && matches!(action, "commit" | "rollback" | "rollback_explicit") {
        let published = publish_alarm_if_transaction_dirty(scope);
        if action == "commit" {
            return Ok(published);
        }
    }
    result
}

pub fn rollback_left_open(scope: &str) -> anyhow::Result<bool> { // SHIELD
    crate::js::turn_watch::uninterrupted(|| { // SHIELD
        close_sync_list_cursors(scope);
        close_sql_cursors(scope);
        dbs(|cells| { // SHIELD
            if let Some(cell) = cells.borrow_mut().get_mut(scope) { // SHIELD
                cell.synchronous = (0, 0); // SHIELD
            } // SHIELD
        }); // SHIELD
        let open = with(scope, |connection| { // SHIELD
            if connection.is_autocommit() {
                return Ok(false);
            }
            without_sql_authorizer(connection, || connection.execute_batch("ROLLBACK"))
                .context("roll back a transaction that was left open")?; // SHIELD
            anyhow::Ok(true) // SHIELD
        }); // SHIELD
        let open = match open.transpose() { // SHIELD
            Ok(open) => open.unwrap_or(false), // SHIELD
            Err(error) => {
                sql_critical_errors(|errors| {
                    errors
                        .borrow_mut()
                        .insert(scope.to_string(), format!("{error:#}")); // SHIELD
                }); // SHIELD
                return Err(error);
            }
        };
        let lost = sql_critical_errors(|errors| errors.borrow_mut().remove(scope)).is_some(); // SHIELD
        publish_alarm_if_transaction_dirty(scope);
        Ok(open || lost) // SHIELD
    }) // SHIELD
}




pub fn get_stored(scope: &str, key: &str) -> anyhow::Result<Option<StoredValue>> {
    with(scope, |c| {
        c.prepare_cached(KV_GET_SQL)?
            .query_row([scope, key], |row| Ok(stored_value(row.get_ref(0)?)))
            .optional()
            .map_err(Into::into)
    })
    .unwrap_or_else(|| Err(anyhow::anyhow!("no db for {scope}")))
}

pub fn get_many_stored(scope: &str, keys: &[String]) -> anyhow::Result<Vec<(String, StoredValue)>> {
    let mut keys = keys.to_vec();
    keys.sort();
    keys.dedup();
    with(scope, |c| {
        let mut statement = c.prepare_cached(KV_GET_SQL)?;
        let mut values = Vec::new();
        for key in keys {
            if let Some(value) = statement
                .query_row(rusqlite::params![scope, key], |row| {
                    Ok(stored_value(row.get_ref(0)?))
                })
                .optional()?
            {
                values.push((key, value));
            }
        }
        Ok(values)
    })
    .unwrap_or_else(|| Err(anyhow::anyhow!("no db for {scope}")))
}

fn with_application_storage_write<T>(
    scope: &str,
    write: impl FnOnce(&mut Connection) -> anyhow::Result<T>,
) -> anyhow::Result<T> {
    require_sql_healthy(scope).map_err(anyhow::Error::msg)?;
    with_mut(scope, |connection| {
        let started_in_transaction = !connection.is_autocommit();
        write(connection).inspect_err(|error| {
            let result_code = error.chain().find_map(|cause| {
                let rusqlite::Error::SqliteFailure(failure, _) =
                    cause.downcast_ref::<rusqlite::Error>()?
                else {
                    return None;
                };
                Some(failure.extended_code)
            });
            if let Some(result_code) = result_code {
                let database = unsafe { connection.handle() };
                record_sqlite_operation_failure(
                    scope,
                    database,
                    started_in_transaction,
                    result_code,
                    &error.to_string(),
                );
            }
        })
    })
    .unwrap_or_else(|| Err(anyhow::anyhow!("no db for {scope}")))
}

pub fn put_serialized(scope: &str, key: &str, value: &[u8]) -> anyhow::Result<()> {
    with_application_storage_write(scope, |c| {
        c.prepare_cached(KV_PUT_SQL)?
            .execute(rusqlite::params![scope, key, value])
            .map(|_| ())
            .map_err(Into::into)
    })
}

pub fn put_many_serialized(scope: &str, entries: &[(String, Vec<u8>)]) -> anyhow::Result<()> {
    if entries.is_empty() {
        return with(scope, |_| ()).ok_or_else(|| anyhow::anyhow!("no db for {scope}"));
    }
    with_application_storage_write(scope, |c| {
        without_sql_authorizer_mut(c, |c| {
            let write = |c: &Connection| -> anyhow::Result<()> {
                let mut statement = c.prepare_cached(KV_PUT_SQL)?;
                for (key, value) in entries {
                    statement.execute(rusqlite::params![scope, key, value])?;
                }
                Ok(())
            };
            if !c.is_autocommit() {
                return with_batch_savepoint(c, write);
            }
            let transaction =
                c.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
            write(&transaction)?;
            transaction.commit()?;
            Ok(())
        })
    })
}

pub fn delete(scope: &str, key: &str) -> anyhow::Result<bool> {
    with_application_storage_write(scope, |c| {
        c.prepare_cached(KV_DELETE_SQL)?
            .execute([scope, key])
            .map(|n| n > 0)
            .map_err(Into::into)
    })
}

pub fn delete_many(scope: &str, keys: &[String]) -> anyhow::Result<usize> {
    if keys.is_empty() {
        return with(scope, |_| 0).ok_or_else(|| anyhow::anyhow!("no db for {scope}"));
    }
    with_application_storage_write(scope, |c| {
        without_sql_authorizer_mut(c, |c| {
            if !c.is_autocommit() {
                return with_batch_savepoint(c, |c| {
                    let mut statement = c.prepare_cached(KV_DELETE_SQL)?;
                    let mut deleted = 0;
                    for key in keys {
                        deleted += statement.execute(rusqlite::params![scope, key])?;
                    }
                    Ok(deleted)
                });
            }
            let transaction =
                c.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
            let mut deleted = 0;
            {
                let mut statement = transaction.prepare_cached(KV_DELETE_SQL)?;
                for key in keys {
                    deleted += statement.execute(rusqlite::params![scope, key])?;
                }
            }
            transaction.commit()?;
            Ok(deleted)
        })
    })
}

pub fn list_stored_with_options(
    scope: &str,
    begin: Option<&str>,
    end: Option<&str>,
    start_after: Option<&str>,
    prefix: Option<&str>,
    limit: Option<usize>,
    reverse: bool,
) -> anyhow::Result<Vec<(String, StoredValue)>> {
    with(scope, |c| {
        let (query, parameters) =
            list_query(scope, begin, end, start_after, prefix, limit, reverse);
        let mut statement = c.prepare(&query)?;
        let rows = statement.query_map(rusqlite::params_from_iter(parameters), |row| {
            Ok((row.get(0)?, stored_value(row.get_ref(1)?)))
        })?;
        Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
    })
    .unwrap_or_else(|| Err(anyhow::anyhow!("no db for {scope}")))
}

fn list_query(
    scope: &str,
    begin: Option<&str>,
    end: Option<&str>,
    start_after: Option<&str>,
    prefix: Option<&str>,
    limit: Option<usize>,
    reverse: bool,
) -> (String, Vec<rusqlite::types::Value>) {
    use rusqlite::types::Value;

    let order = if reverse { "DESC" } else { "ASC" };
    let mut query = String::from("SELECT k,v FROM _cf_KV WHERE scope=?");
    let mut parameters = vec![Value::Text(scope.to_string())];
    if let Some(begin) = begin {
        query.push_str(" AND k>=?");
        parameters.push(Value::Text(begin.to_string()));
    }
    if let Some(start_after) = start_after {
        query.push_str(" AND k>?");
        parameters.push(Value::Text(start_after.to_string()));
    }
    if let Some(end) = end {
        query.push_str(" AND k<?");
        parameters.push(Value::Text(end.to_string()));
    }
    if let Some(prefix) = prefix {
        query.push_str(" AND k>=?");
        parameters.push(Value::Text(prefix.to_string()));
        if let Some(upper_bound) = prefix_upper_bound(prefix) {
            query.push_str(" AND k<?");
            parameters.push(Value::Text(upper_bound));
        }
    }
    query.push_str(&format!(" ORDER BY k {order} LIMIT ?"));
    parameters.push(Value::Integer(
        limit.unwrap_or(usize::MAX).min(i64::MAX as usize) as i64,
    ));
    (query, parameters)
}

fn sqlite_failure(database: *mut rusqlite::ffi::sqlite3, operation: &str) -> anyhow::Error {
    let detail = unsafe {
        CStr::from_ptr(rusqlite::ffi::sqlite3_errmsg(database))
            .to_string_lossy()
            .into_owned()
    };
    anyhow::anyhow!("{operation}: {detail}")
}

pub fn sql_critical_error(scope: &str) -> Option<String> {
    sql_critical_errors(|errors| errors.borrow().get(scope).cloned())
}

fn require_sql_healthy(scope: &str) -> Result<(), String> {
    match sql_critical_error(scope) {
        Some(error) => Err(error),
        None => Ok(()),
    }
}

fn record_sqlite_operation_failure(
    scope: &str,
    database: *mut rusqlite::ffi::sqlite3,
    started_in_transaction: bool,
    result_code: i32,
    error: &str,
) {
    const _: () = assert!(
        cellobjects_engine_logic::sqlite::SQLITE_FULL == rusqlite::ffi::SQLITE_FULL // SHIELD
            && cellobjects_engine_logic::sqlite::SQLITE_IOERR == rusqlite::ffi::SQLITE_IOERR // SHIELD
            && cellobjects_engine_logic::sqlite::SQLITE_NOMEM == rusqlite::ffi::SQLITE_NOMEM // SHIELD
            && cellobjects_engine_logic::sqlite::SQLITE_INTERRUPT // SHIELD
                == rusqlite::ffi::SQLITE_INTERRUPT,
    );
    let now_autocommit = unsafe { rusqlite::ffi::sqlite3_get_autocommit(database) != 0 };
    if cellobjects_engine_logic::sqlite::poisons_actor( // SHIELD
        result_code,
        started_in_transaction,
        now_autocommit, // SHIELD
    ) {
        sql_critical_errors(|errors| {
            errors
                .borrow_mut()
                .entry(scope.to_string())
                .or_insert_with(|| error.to_string());
        });
    }
}

fn sqlite_operation_failure(
    scope: &str,
    database: *mut rusqlite::ffi::sqlite3,
    started_in_transaction: bool,
    result_code: i32,
    operation: &str,
) -> anyhow::Error {
    let error = sqlite_failure(database, operation);
    record_sqlite_operation_failure(
        scope,
        database,
        started_in_transaction,
        result_code,
        &error.to_string(),
    );
    error
}

unsafe fn bind_cursor_value(
    statement: *mut rusqlite::ffi::sqlite3_stmt,
    index: i32,
    value: &rusqlite::types::Value,
) -> Result<(), i32> {
    use rusqlite::types::Value;
    let result = match value {
        Value::Null => rusqlite::ffi::sqlite3_bind_null(statement, index),
        Value::Integer(value) => rusqlite::ffi::sqlite3_bind_int64(statement, index, *value),
        Value::Real(value) => rusqlite::ffi::sqlite3_bind_double(statement, index, *value),
        Value::Text(value) => rusqlite::ffi::sqlite3_bind_text(
            statement,
            index,
            value.as_ptr().cast(),
            value.len().min(i32::MAX as usize) as i32,
            rusqlite::ffi::SQLITE_TRANSIENT(),
        ),
        Value::Blob(value) => rusqlite::ffi::sqlite3_bind_blob(
            statement,
            index,
            value.as_ptr().cast(),
            value.len().min(i32::MAX as usize) as i32,
            rusqlite::ffi::SQLITE_TRANSIENT(),
        ),
    };
    if result == rusqlite::ffi::SQLITE_OK {
        Ok(())
    } else {
        Err(result)
    }
}

fn close_sync_list_cursors(scope: &str) {
    sync_list_cursors(|cursors| {
        cursors
            .borrow_mut()
            .retain(|_, cursor| cursor.scope != scope);
    });
}

fn close_sql_cursors(scope: &str) {
    sql_cursors(|cursors| {
        cursors
            .borrow_mut()
            .retain(|_, cursor| cursor.scope != scope);
    });
}

pub fn sync_list_start(
    scope: &str,
    begin: Option<&str>,
    end: Option<&str>,
    start_after: Option<&str>,
    prefix: Option<&str>,
    limit: Option<usize>,
    reverse: bool,
) -> anyhow::Result<u64> {
    close_sync_list_cursors(scope);
    with(scope, |_| ()).ok_or_else(|| anyhow::anyhow!("no db for {scope}"))?;
    let lower = match (begin.max(prefix), start_after) {
        (Some(begin), Some(after)) if begin > after => Bound::Included(begin.to_string()),
        (_, Some(after)) => Bound::Excluded(after.to_string()),
        (Some(begin), None) => Bound::Included(begin.to_string()),
        (None, None) => Bound::Unbounded,
    };
    let end = end
        .map(str::to_string)
        .into_iter()
        .chain(prefix.and_then(prefix_upper_bound))
        .min();
    let cursor = SyncListCursor {
        scope: scope.to_string(),
        lower,
        end,
        remaining: limit.unwrap_or(usize::MAX).min(i64::MAX as usize),
        reverse,
    };
    let id = NEXT_SYNC_LIST_CURSOR.fetch_add(1, Ordering::Relaxed);
    sync_list_cursors(|cursors| cursors.borrow_mut().insert(id, cursor));
    Ok(id)
}

pub fn sync_list_next(cursor_id: u64) -> anyhow::Result<Option<(String, StoredValue)>> {
    sync_list_cursors(|cursors| {
        let mut cursors = cursors.borrow_mut();
        let cursor = cursors
            .get_mut(&cursor_id)
            .ok_or_else(|| anyhow::anyhow!("sync KV cursor was invalidated"))?;
        if cursor.remaining == 0 {
            cursors.remove(&cursor_id);
            return Ok(None);
        }
        let result = with(&cursor.scope, |connection| -> anyhow::Result<_> {
            let (begin, start_after) = match &cursor.lower {
                Bound::Included(key) => (Some(key.as_str()), None),
                Bound::Excluded(key) => (None, Some(key.as_str())),
                Bound::Unbounded => (None, None),
            };
            let (query, parameters) = list_query(
                &cursor.scope,
                begin,
                cursor.end.as_deref(),
                start_after,
                None,
                Some(1),
                cursor.reverse,
            );
            let mut statement = connection.prepare_cached(&query)?;
            Ok(statement
                .query_row(rusqlite::params_from_iter(parameters), |row| {
                    Ok((row.get::<_, String>(0)?, stored_value(row.get_ref(1)?)))
                })
                .optional()?)
        })
        .unwrap_or_else(|| Err(anyhow::anyhow!("no db for {}", cursor.scope)));
        match result {
            Ok(Some((key, value))) => {
                if cursor.reverse {
                    cursor.end = Some(key.clone());
                } else {
                    cursor.lower = Bound::Excluded(key.clone());
                }
                cursor.remaining -= 1;
                Ok(Some((key, value)))
            }
            other => {
                cursors.remove(&cursor_id);
                other
            }
        }
    })
}

fn prefix_upper_bound(prefix: &str) -> Option<String> {
    let mut characters = prefix.chars().collect::<Vec<_>>();
    for index in (0..characters.len()).rev() {
        let mut next = characters[index] as u32 + 1;
        while next <= char::MAX as u32 {
            if let Some(character) = char::from_u32(next) {
                characters.truncate(index);
                characters.push(character);
                return Some(characters.into_iter().collect());
            }
            next += 1;
        }
    }
    None
}

pub fn set_actor_name(scope: &str, name: &str) -> anyhow::Result<()> {
    with(scope, |connection| -> anyhow::Result<()> {
        connection.execute(
            "INSERT INTO _cf_METADATA(scope, actor_name) VALUES(?1, ?2) \
             ON CONFLICT(scope) DO NOTHING",
            rusqlite::params![scope, name],
        )?;
        let stored: Option<String> = connection
            .query_row(
                "SELECT actor_name FROM _cf_METADATA WHERE scope=?1",
                [scope],
                |row| row.get(0),
            )
            .optional()?;
        if stored.as_deref() != Some(name) {
            anyhow::bail!("actor name conflicts with persisted identity for {scope}");
        }
        Ok(())
    })
    .unwrap_or_else(|| Err(anyhow::anyhow!("no db for {scope}")))
}

pub fn get_actor_name(scope: &str) -> anyhow::Result<Option<String>> {
    with(scope, |connection| {
        connection
            .query_row(
                "SELECT actor_name FROM _cf_METADATA WHERE scope=?1",
                [scope],
                |row| row.get(0),
            )
            .optional()
            .map_err(Into::into)
    })
    .unwrap_or_else(|| Err(anyhow::anyhow!("no db for {scope}")))
}

pub fn delete_all_with_alarm(scope: &str, delete_alarm: bool) -> anyhow::Result<()> {
    let result = with_application_storage_write(scope, |c| -> anyhow::Result<()> {
        let mut statement = c.prepare(
            "SELECT name FROM sqlite_schema WHERE type='table' AND name NOT LIKE 'sqlite_%'",
        )?;
        let tables = statement
            .query_map([], |row| row.get::<_, String>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        drop(statement);
        refuse_internal_writes(c, false)?; // SHIELD
        let result = without_sql_authorizer(c, || { // SHIELD
            c.execute_batch("PRAGMA foreign_keys=OFF; BEGIN IMMEDIATE;")?;
            let result = (|| -> anyhow::Result<()> {
                for table in tables {
                    if matches!(table.as_str(), "_cf_METADATA" | "_cf_ALARM") {
                        continue;
                    }
                    if cellobjects_ltx::db::is_control_table(&table) {
                        continue;
                    }
                    let quoted = table.replace('"', "\"\"");
                    c.execute_batch(&format!("DROP TABLE IF EXISTS \"{quoted}\";"))?;
                }
                if delete_alarm {
                    c.execute("DELETE FROM _cf_ALARM WHERE scope=?1", [scope])?;
                }
                c.execute_batch("COMMIT;")?;
                schema(c)?;
                Ok(())
            })();
            if result.is_err() {
                let _ = c.execute_batch("ROLLBACK;");
            }
            let _ = c.execute_batch("PRAGMA foreign_keys=ON;");
            result
        });
        refuse_internal_writes(c, true)?; // SHIELD
        result // SHIELD
    });
    if result.is_ok() && delete_alarm {
        publish_alarm(scope);
    }
    result
}

pub fn set_alarm(scope: &str, at_ms: i64) -> anyhow::Result<Option<i64>> {
    with_application_storage_write(scope, |c| {
        c.execute(
            "INSERT INTO _cf_ALARM(scope,at_ms,retry,counted_retry,generation) \
             VALUES(?1,?2,0,0,random()) \
             ON CONFLICT(scope) DO UPDATE SET \
               at_ms=excluded.at_ms, retry=0, counted_retry=0, generation=random()",
            rusqlite::params![scope, at_ms],
        )
        .map(|_| ())
        .map_err(Into::into)
    })?;
    Ok(publish_alarm(scope))
}

pub fn get_alarm(scope: &str) -> anyhow::Result<Option<i64>> {
    let alarm = alarm_state(scope)?; // SHIELD
    let hidden_during_handler = active_alarms(|alarms| {
        alarms
            .borrow()
            .get(scope)
            .is_some_and(|active| active.generation == alarm.map(|(_, generation)| generation))
    });
    Ok(if hidden_during_handler { // SHIELD
        None
    } else {
        alarm.map(|(at_ms, _)| at_ms)
    })
}

pub fn delete_alarm(scope: &str) -> anyhow::Result<()> {
    with_application_storage_write(scope, |c| {
        c.execute("DELETE FROM _cf_ALARM WHERE scope=?1", [scope])
            .map(|_| ())
            .map_err(Into::into)
    })?;
    let _ = publish_alarm(scope);
    Ok(())
}

pub fn take_alarm_moves() -> Vec<(String, cellobjects_engine_logic::wake::AlarmSnapshot)> { // SHIELD
    alarm_moves(|moves| moves.borrow_mut().drain().collect())
}

pub fn alarm_is_deferred(scope: &str) -> bool { // SHIELD
    alarm_deferred(|deferred| deferred.contains_key(scope)) // SHIELD
} // SHIELD

pub fn await_deferred_alarm(scope: &str, request: Option<crate::engine_api::RequestId>) { // SHIELD
    alarm_deferred(|deferred| { // SHIELD
        let requests = deferred.entry(scope.to_string()).or_default(); // SHIELD
        if !requests.contains(&request) { // SHIELD
            requests.push(request); // SHIELD
        } // SHIELD
    }); // SHIELD
} // SHIELD

#[allow(clippy::type_complexity)] // SHIELD
pub fn take_deferred_alarm( // SHIELD
    scope: &str,
) -> anyhow::Result<
    Option<(
        cellobjects_engine_logic::wake::AlarmSnapshot, // SHIELD
        Vec<Option<crate::engine_api::RequestId>>, // SHIELD
    )>, // SHIELD
> { // SHIELD
    if !alarm_is_deferred(scope) || with(scope, |c| !c.is_autocommit()).unwrap_or(false) { // SHIELD
        return Ok(None);
    }
    let alarm = alarm_snapshot(scope)?; // SHIELD
    alarm_moves(|moves| {
        moves.borrow_mut().insert(scope.to_string(), alarm); // SHIELD
    }); // SHIELD
    Ok(alarm_deferred(|deferred| deferred.remove(scope)).map(|requests| (alarm, requests))) // SHIELD
}

fn publish_alarm(scope: &str) -> Option<i64> {
    if !with(scope, |connection| connection.is_autocommit())? { // SHIELD
        alarm_dirty(|dirty| {
            dirty.borrow_mut().insert(scope.to_string());
        });
        return None;
    }
    alarm_dirty(|dirty| {
        dirty.borrow_mut().remove(scope);
    });
    match alarm_snapshot(scope) {
        Ok(snapshot) => { // SHIELD
            alarm_moves(|moves| {
                moves.borrow_mut().insert(scope.to_string(), snapshot);
            });
            Some(snapshot.at_ms().unwrap_or(-1)) // SHIELD
        }
        Err(error) => {
            tracing::debug!(event = "alarm_version_deferred", %scope, %error); // SHIELD
            alarm_deferred(|deferred| { // SHIELD
                deferred.entry(scope.to_string()).or_default(); // SHIELD
            }); // SHIELD
            None // SHIELD
        } // SHIELD
    } // SHIELD
}

fn publish_alarm_if_transaction_dirty(scope: &str) -> Option<i64> {
    let dirty = alarm_dirty(|scopes| scopes.borrow().contains(scope));
    if dirty {
        publish_alarm(scope)
    } else {
        None
    }
}

pub fn due_alarm_entry(scope: &str, now_ms: i64) -> anyhow::Result<Option<(i64, i64)>> { // SHIELD
    with(scope, |c| {
        c.query_row(
            "SELECT at_ms,retry FROM _cf_ALARM WHERE scope=?1 AND at_ms<=?2",
            rusqlite::params![scope, now_ms],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()
    })
    .transpose()
    .map(Option::flatten) // SHIELD
    .context("read the due alarm") // SHIELD
}

fn alarm_state(scope: &str) -> anyhow::Result<Option<(i64, i64)>> { // SHIELD
    with(scope, |connection| {
        connection
            .query_row(
                "SELECT at_ms,generation FROM _cf_ALARM WHERE scope=?1",
                [scope],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()
    })
    .transpose()
    .map(Option::flatten) // SHIELD
    .context("read the alarm") // SHIELD
}

pub fn persisted_alarm(
    db_path: &str,
    scope: &str,
    vfs: Option<&str>,
) -> anyhow::Result<Option<(i64, i64, u32, u32)>> { // SHIELD
    if vfs.is_none() // SHIELD
        && !std::path::Path::new(db_path) // SHIELD
            .try_exists() // SHIELD
            .context("look for the database")? // SHIELD
    { // SHIELD
        return Ok(None);
    }
    let connection = match vfs {
        Some(vfs) => rusqlite::Connection::open_with_flags_and_vfs(
            db_path,
            rusqlite::OpenFlags::default(),
            vfs,
        ),
        None => rusqlite::Connection::open_with_flags(
            db_path,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        ),
    }
    .context("open the database to read its alarm")?; // SHIELD
    let table: Option<i64> = connection // SHIELD
        .query_row( // SHIELD
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='_cf_ALARM'", // SHIELD
            [],
            |row| row.get(0),
        )
        .optional()
        .context("look for the alarm table")?; // SHIELD
    if table.is_none() { // SHIELD
        return Ok(None);
    }
    connection
        .query_row(
            "SELECT at_ms,generation,retry,counted_retry FROM _cf_ALARM WHERE scope=?1",
            [scope],
            |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get::<_, i64>(2)? as u32,
                    row.get::<_, i64>(3)? as u32,
                ))
            },
        )
        .optional()
        .context("read the persisted alarm") // SHIELD
}

pub fn begin_alarm_handler(scope: &str, fired_at_ms: i64, extra: i64) -> anyhow::Result<()> { // SHIELD
    let generation = alarm_state(scope)?.map(|(_, generation)| generation); // SHIELD
    active_alarms(|alarms| {
        alarms.borrow_mut().insert(
            scope.to_string(),
            ActiveAlarm {
                fired_at_ms,
                generation,
                extra,
            },
        );
    });
    Ok(())
}

pub fn finish_alarm_handler(scope: &str, succeeded: bool, now_ms: i64) {
    finish_alarm_handler_with_retry_policy(scope, succeeded, now_ms, true);
}

pub fn finish_alarm_handler_with_retry_policy(
    scope: &str,
    succeeded: bool,
    now_ms: i64,
    retry_counts_against_limit: bool,
) {
    let active = active_alarms(|alarms| alarms.borrow_mut().remove(scope));
    let Some(active) = active else {
        return;
    };
    let current_generation = match alarm_state(scope) { // SHIELD
        Ok(alarm) => alarm.map(|(_, generation)| generation), // SHIELD
        Err(error) => {
            tracing::warn!(event = "alarm_outcome_not_recorded", %scope, %error); // SHIELD
            return; // SHIELD
        } // SHIELD
    }; // SHIELD
    if active.generation != current_generation {
        return;
    }
    if succeeded {
        with(scope, |connection| {
            connection.execute(
                "DELETE FROM _cf_ALARM WHERE scope=?1 AND at_ms=?2",
                rusqlite::params![scope, active.fired_at_ms],
            )
        });
        publish_alarm(scope);
    } else {
        bump_alarm_with_policy(scope, now_ms, retry_counts_against_limit, active.extra); // SHIELD
    } // SHIELD
} // SHIELD

pub fn engine_deaths_give_up(scope: &str, extra: i64, now_ms: i64) -> anyhow::Result<bool> { // SHIELD
    let read = with(scope, |c| { // SHIELD
        c.query_row(
            "SELECT retry,counted_retry FROM _cf_ALARM WHERE scope=?1",
            [scope],
            |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?)), // SHIELD
        ) // SHIELD
        .optional() // SHIELD
    }) // SHIELD
    .ok_or_else(|| anyhow::anyhow!("no connection for {scope}"))? // SHIELD
    .context("read the alarm's retry counts")?; // SHIELD
    let Some((retry, counted_retry)) = read else { // SHIELD
        return Ok(false);
    };
    let before = extra.saturating_sub(1); // SHIELD
    if cellobjects_engine_logic::alarm::alarm_retry( // SHIELD
        now_ms, // SHIELD
        retry + before, // SHIELD
        counted_retry + before, // SHIELD
        true, // SHIELD
    ) // SHIELD
    .is_some() // SHIELD
    { // SHIELD
        return Ok(false);
    }
    with(scope, |c| {
        c.execute("DELETE FROM _cf_ALARM WHERE scope=?1", [scope])
    })
    .ok_or_else(|| anyhow::anyhow!("no connection for {scope}"))? // SHIELD
    .context("give the alarm up")?; // SHIELD
    publish_alarm(scope);
    Ok(true)
}

pub fn bump_alarm_with_policy(scope: &str, now_ms: i64, counts_against_limit: bool, extra: i64) { // SHIELD
    with(scope, |c| {
        let (retry, counted_retry): (i64, i64) = c
            .query_row(
                "SELECT retry,counted_retry FROM _cf_ALARM WHERE scope=?1",
                [scope],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap_or((0, 0));
        let (retry, counted_retry) = (retry + extra, counted_retry + extra); // SHIELD
        match cellobjects_engine_logic::alarm::alarm_retry( // SHIELD
            now_ms,
            retry,
            counted_retry,
            counts_against_limit,
        ) {
            None => {
                let _ = c.execute("DELETE FROM _cf_ALARM WHERE scope=?1", [scope]);
            }
            Some(at_ms) => {
                let _ = c.execute(
                    "UPDATE _cf_ALARM SET at_ms=?2, retry=?3+1, \
                       counted_retry=?4+?5 WHERE scope=?1", // SHIELD for lines 3722-3723
                    rusqlite::params![
                        scope,
                        at_ms,
                        retry,
                        counted_retry,
                        i64::from(counts_against_limit)
                    ],
                );
            }
        }
    });
    publish_alarm(scope);
}
