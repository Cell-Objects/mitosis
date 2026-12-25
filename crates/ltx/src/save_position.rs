// Lines that end in "SHIELD" are new or changed by Reactive Technologies LLC,
// Copyright 2026. What is new in them is under the PolyForm Shield License 1.0.0
// only: see LICENSE at the top of the repository. The other lines stay under the
// licenses that NOTICE and THIRD-PARTY-NOTICES.txt name.

use std::cell::Cell; // SHIELD

use rusqlite::ffi;
use rusqlite::Connection;

#[derive(Default)]
pub struct SavePosition { // SHIELD
    written: Cell<u64>, // SHIELD
    version: Cell<u64>, // SHIELD
    asked: Cell<u64>, // SHIELD
    unread: Cell<bool>, // SHIELD
} // SHIELD

impl SavePosition { // SHIELD
    pub fn now(&self, connection: &Connection) -> u64 { // SHIELD
        self.look(connection); // SHIELD
        self.add(Ok(0), data_version(connection)); // SHIELD
        self.written.get() + self.version.get() // SHIELD
    } // SHIELD

    pub fn proof_asked(&self) { // SHIELD
        self.asked.set(self.written.get()); // SHIELD
    } // SHIELD

    pub fn proof_dropped(&self) { // SHIELD
        self.asked.set(0); // SHIELD
    } // SHIELD

    pub fn unasked(&self, connection: &Connection) -> Option<u64> { // SHIELD
        self.look(connection); // SHIELD
        if self.written.get() <= self.asked.get() { // SHIELD
            return None; // SHIELD
        } // SHIELD
        let position = self.now(connection); // SHIELD
        self.proof_asked(); // SHIELD
        Some(position)
    }

    fn look(&self, connection: &Connection) { // SHIELD
        self.add(pages_written(connection), Ok(self.version.get())); // SHIELD
    } // SHIELD

    fn add(&self, pages: rusqlite::Result<u64>, version: rusqlite::Result<u64>) { // SHIELD
        let failed = pages.as_ref().err().or(version.as_ref().err()); // SHIELD
        if let Some(error) = failed.filter(|_| !self.unread.replace(true)) { // SHIELD
            tracing::warn!(event = "save_position_unread", %error); // SHIELD
        } // SHIELD
        let maybe = u64::from(failed.is_some()); // SHIELD
        let written = self.written.get() + pages.unwrap_or(0) + maybe; // SHIELD
        self.written.set(written); // SHIELD
        self.version
            .set(self.version.get().max(version.unwrap_or(0))); // SHIELD
    } // SHIELD
} // SHIELD

fn pages_written(connection: &Connection) -> rusqlite::Result<u64> { // SHIELD
    let (mut pages, mut highwater) = (0, 0); // SHIELD
    let code = unsafe { // SHIELD
        ffi::sqlite3_db_status( // SHIELD
            connection.handle(),
            ffi::SQLITE_DBSTATUS_CACHE_WRITE, // SHIELD
            &mut pages, // SHIELD
            &mut highwater,
            1,
        )
    };
    if code != ffi::SQLITE_OK { // SHIELD
        return Err(rusqlite::Error::SqliteFailure(ffi::Error::new(code), None)); // SHIELD
    } // SHIELD
    Ok(pages as u64) // SHIELD
} // SHIELD

fn data_version(connection: &Connection) -> rusqlite::Result<u64> { // SHIELD
    connection // SHIELD
        .prepare_cached("PRAGMA data_version")? // SHIELD
        .query_row([], |row| row.get::<_, i64>(0))
        .map(|version| version as u64) // SHIELD
} // SHIELD
