// Lines that end in "SHIELD" are new or changed by Reactive Technologies LLC,
// Copyright 2026. What is new in them is under the PolyForm Shield License 1.0.0
// only: see LICENSE at the top of the repository. The other lines stay under the
// licenses that NOTICE and THIRD-PARTY-NOTICES.txt name.

use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;
use std::sync::LazyLock; // SHIELD
use std::sync::Mutex;
use std::time::Duration;

use anyhow::Context as _;
use rusqlite::Connection;
use rusqlite::OptionalExtension as _; // SHIELD

use crate::asyncrt;
use crate::host_channels::ask_facets; // SHIELD
use crate::host_channels::FacetReq; // SHIELD
use crate::storage;

const TABLE: &str = // SHIELD
    "CREATE TABLE _cf_FACET (name BLOB PRIMARY KEY, number TEXT NOT NULL) WITHOUT ROWID"; // SHIELD

const SWEEP_AFTER: Duration = Duration::from_secs(10); // SHIELD

const SWEEP_AFTER_VARIABLE: &str = "CELLOBJECTS_ENGINE_TEST_FACET_SWEEP_MS"; // SHIELD

static SWEPT: LazyLock<Mutex<HashMap<(String, u64), HashSet<String>>>> = LazyLock::new(Mutex::default); // SHIELD

const IN_A_TRANSACTION: &str = "A facet cannot be created or deleted while a storage transaction is open, or while the rows of an SQL write have not all been read."; // SHIELD

pub(crate) fn name_of(units: &[u16]) -> Vec<u8> { // SHIELD
    let mut name = Vec::with_capacity(units.len()); // SHIELD
    for character in char::decode_utf16(units.iter().copied()) { // SHIELD
        match character { // SHIELD
            Ok(character) => { // SHIELD
                name.extend_from_slice(character.encode_utf8(&mut [0; 4]).as_bytes()); // SHIELD
            } // SHIELD
            Err(half) => { // SHIELD
                let half = half.unpaired_surrogate(); // SHIELD
                name.extend([ // SHIELD
                    0xE0 | (half >> 12) as u8, // SHIELD
                    0x80 | (half >> 6 & 0x3F) as u8, // SHIELD
                    0x80 | (half & 0x3F) as u8, // SHIELD
                ]); // SHIELD
            } // SHIELD
        } // SHIELD
    } // SHIELD
    name // SHIELD
} // SHIELD

fn is_there(connection: &Connection) -> bool { // SHIELD
    let found = unsafe { // SHIELD
        rusqlite::ffi::sqlite3_table_column_metadata( // SHIELD
            connection.handle(),
            c"main".as_ptr(),
            c"_cf_FACET".as_ptr(), // SHIELD
            std::ptr::null(), // SHIELD
            std::ptr::null_mut(),
            std::ptr::null_mut(),
            std::ptr::null_mut(),
            std::ptr::null_mut(),
            std::ptr::null_mut(),
        )
    };
    found == rusqlite::ffi::SQLITE_OK // SHIELD
} // SHIELD

pub(crate) fn find(parent: &str, name: &[u8]) -> anyhow::Result<Option<String>> { // SHIELD
    storage::with(parent, |connection| { // SHIELD
        if !is_there(connection) { // SHIELD
            return Ok(None);
        }
        connection
            .prepare_cached("SELECT number FROM _cf_FACET WHERE name=?1") // SHIELD
            .and_then(|mut line| line.query_row([name], |row| row.get(0)).optional()) // SHIELD
            .map_err(cannot_read) // SHIELD
    })
    .unwrap_or_else(|| Err(anyhow::anyhow!("no db for {parent}"))) // SHIELD
} // SHIELD

fn cannot_read(error: rusqlite::Error) -> anyhow::Error { // SHIELD
    anyhow::anyhow!("read the list of facets: {error}") // SHIELD
} // SHIELD

pub(crate) fn find_or_create(parent: &str, name: &[u8]) -> anyhow::Result<String> { // SHIELD
    if let Some(number) = find(parent, name)? { // SHIELD
        return Ok(number); // SHIELD
    } // SHIELD
    let epoch = storage::activation_epoch(parent).with_context(|| format!("no db for {parent}"))?; // SHIELD
    let number = new_number(epoch); // SHIELD
    write(parent, |connection| { // SHIELD
        if !is_there(connection) { // SHIELD
            connection.execute_batch(TABLE)?; // SHIELD
        } // SHIELD
        connection.execute(
            "INSERT INTO _cf_FACET(name, number) VALUES(?1, ?2)", // SHIELD
            rusqlite::params![name, number], // SHIELD
        )?; // SHIELD
        Ok(()) // SHIELD
    })?; // SHIELD
    Ok(number) // SHIELD
} // SHIELD

pub(crate) fn delete(parent: &str, name: &[u8]) -> anyhow::Result<Option<String>> { // SHIELD
    let number = find(parent, name)?; // SHIELD
    if number.is_some() { // SHIELD
        can_change(parent)?; // SHIELD
        storage::flush_writes(parent).map_err(anyhow::Error::msg)?; // SHIELD
        write(parent, |connection| { // SHIELD
            connection.execute("DELETE FROM _cf_FACET WHERE name=?1", [name])?; // SHIELD
            Ok(()) // SHIELD
        })?; // SHIELD
    } // SHIELD
    Ok(number) // SHIELD
} // SHIELD

fn living(parent: &str) -> anyhow::Result<Option<HashSet<String>>> { // SHIELD
    let read = |connection: &Connection| { // SHIELD
        if !is_there(connection) { // SHIELD
            return Ok(None);
        }
        connection
            .prepare_cached("SELECT number FROM _cf_FACET")? // SHIELD
            .query_map([], |row| row.get(0))?
            .collect::<rusqlite::Result<_>>() // SHIELD
            .map(Some) // SHIELD
    }; // SHIELD
    storage::with(parent, read) // SHIELD
        .unwrap_or(Ok(None)) // SHIELD
        .map_err(cannot_read) // SHIELD
} // SHIELD

pub(crate) fn dead( // SHIELD
    scope: &str, // SHIELD
    parent: &storage::StorageIdentity,
    mut stored: Vec<String>, // SHIELD
) -> anyhow::Result<Vec<String>> {
    if !is_open_as(scope, parent) { // SHIELD
        return Ok(Vec::new());
    }
    let Some(living) = living(scope)? else { // SHIELD
        return Ok(Vec::new());
    };
    stored.retain(|number| !living.contains(number)); // SHIELD
    Ok(stored) // SHIELD
} // SHIELD

fn is_open_as(scope: &str, parent: &storage::StorageIdentity) -> bool { // SHIELD
    storage::place_of(scope) // SHIELD
        .is_some_and(|open| (open.epoch, &open.place) == (parent.epoch, &parent.place)) // SHIELD
} // SHIELD

pub(crate) fn begin_sweep(scope: &str, parent: &storage::StorageIdentity) -> bool { // SHIELD
    let owner = (parent.root_scope.clone(), parent.epoch); // SHIELD
    is_open_as(scope, parent) // SHIELD
        && SWEPT.lock().unwrap().entry(owner).or_default().insert(parent.place.clone()) // SHIELD
} // SHIELD

pub(crate) fn forget_sweeps(room: &str, epoch: u64) { // SHIELD
    SWEPT.lock().unwrap().remove(&(room.to_string(), epoch)); // SHIELD
} // SHIELD

pub(crate) fn sweep_later(scope: &str) { // SHIELD
    if storage::with(scope, is_there) != Some(true) { // SHIELD
        return; // SHIELD
    } // SHIELD
    let (Some(slot), Some(parent)) = (crate::pool::current_slot(), storage::place_of(scope)) else { // SHIELD
        return; // SHIELD
    }; // SHIELD
    let slot = Arc::downgrade(&slot); // SHIELD
    let scope = scope.to_string();
    let after = std::env::var(SWEEP_AFTER_VARIABLE) // SHIELD
        .ok() // SHIELD
        .and_then(|millis| millis.parse().ok()) // SHIELD
        .map_or(SWEEP_AFTER, Duration::from_millis); // SHIELD
    asyncrt::spawn(async move {
        asyncrt::sleep(after).await; // SHIELD
        let begins = match slot.upgrade() { // SHIELD
            Some(slot) => slot.turn_if_there(|worker| worker.begin_sweep(&scope, &parent)).await, // SHIELD
            None => None, // SHIELD
        }; // SHIELD
        if begins != Some(true) { // SHIELD
            return; // SHIELD
        } // SHIELD
        let stored = ask_facets(|reply| FacetReq::List { // SHIELD
            room: parent.root_scope.clone(), // SHIELD
            epoch: parent.epoch,
            parent: parent.place.clone(), // SHIELD
            reply, // SHIELD
        }); // SHIELD
        let stored = match stored.await { // SHIELD
            Ok(stored) if !stored.is_empty() => stored, // SHIELD
            Ok(_) => return, // SHIELD
            Err(error) => {
                tracing::debug!(parent = %parent.place, %error, "no sweep of an object's facets"); // SHIELD
                return; // SHIELD
            } // SHIELD
        }; // SHIELD
        if let Some(slot) = slot.upgrade() { // SHIELD
            slot.turn_if_there(|worker| worker.sweep_facets(&scope, parent, stored)) // SHIELD
                .await; // SHIELD
        } // SHIELD
    }); // SHIELD
} // SHIELD

pub(crate) fn clear(connection: &Connection) -> rusqlite::Result<Vec<String>> { // SHIELD
    if !is_there(connection) { // SHIELD
        return Ok(Vec::new());
    }
    connection
        .prepare("DELETE FROM _cf_FACET RETURNING number")? // SHIELD
        .query_map([], |row| row.get(0))?
        .collect()
}

fn write(
    parent: &str, // SHIELD
    change: impl FnOnce(&Connection) -> anyhow::Result<()>, // SHIELD
) -> anyhow::Result<()> {
    can_change(parent)?; // SHIELD
    storage::with_application_storage_write(parent, |connection| { // SHIELD
        storage::with_batch_savepoint(connection, change) // SHIELD
    }) // SHIELD
    .map_err(|error| anyhow::anyhow!("write the list of facets: {error}")) // SHIELD
} // SHIELD

fn can_change(parent: &str) -> anyhow::Result<()> { // SHIELD
    let is_open = |connection: &Connection| { // SHIELD
        !connection.is_autocommit() || storage::has_uncommitted_write(connection) // SHIELD
    }; // SHIELD
    anyhow::ensure!(
        storage::with(parent, is_open) != Some(true), // SHIELD
        IN_A_TRANSACTION // SHIELD
    ); // SHIELD
    Ok(()) // SHIELD
} // SHIELD

fn new_number(epoch: u64) -> String { // SHIELD
    let mut digits = [0; 8]; // SHIELD
    getrandom::fill(&mut digits).expect("OS random source unavailable"); // SHIELD
    format!("{epoch}-{:016x}", u64::from_be_bytes(digits)) // SHIELD
} // SHIELD
