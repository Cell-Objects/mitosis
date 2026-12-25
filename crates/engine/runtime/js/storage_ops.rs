// Lines that end in "SHIELD" are new or changed by Reactive Technologies LLC,
// Copyright 2026. What is new in them is under the PolyForm Shield License 1.0.0
// only: see LICENSE at the top of the repository. The other lines stay under the
// licenses that NOTICE and THIRD-PARTY-NOTICES.txt name.

use super::*;

pub(super) fn op_storage_get(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let scope_s = args.get(0).to_rust_string_lossy(scope);
    let key = args.get(1).to_rust_string_lossy(scope);
    match storage::get_stored(&scope_s, &key) {
        Ok(Some(value)) => {
            if let Some((value, _)) = deserialize_stored(scope, value, args.get(2)) {
                rv.set(value);
            }
        }
        Ok(None) => rv.set(v8::undefined(scope).into()),
        Err(error) => throw_storage_error(scope, "get", error),
    }
}
pub(super) fn op_storage_get_many(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let cell = args.get(0).to_rust_string_lossy(scope);
    let keys = match storage_string_array(scope, args.get(1)) {
        Ok(keys) => keys,
        Err(error) => {
            throw_storage_error(scope, "get", error);
            return;
        }
    };
    match storage::get_many_stored(&cell, &keys) {
        Ok(entries) => {
            let sentinel = args.get(2);
            if let Some((map, tagged)) = storage_entries_map(scope, entries, sentinel) {
                rv.set(if tagged {
                    wrap_stored(scope, sentinel, map.into())
                } else {
                    map.into()
                });
            }
        }
        Err(error) => throw_storage_error(scope, "get", error),
    }
}
pub(super) fn op_storage_put(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    _rv: v8::ReturnValue<v8::Value>,
) {
    let s = args.get(0).to_rust_string_lossy(scope);
    let k = args.get(1).to_rust_string_lossy(scope);
    let Some(value) = serialize_storage_value(scope, args.get(2)) else {
        return;
    };
    if let Err(error) = storage::put_serialized(&s, &k, &value) {
        throw_storage_error(scope, "put", error);
    }
}
pub(super) fn op_storage_put_many(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    _rv: v8::ReturnValue<v8::Value>,
) {
    let cell = args.get(0).to_rust_string_lossy(scope);
    let Ok(entries) = v8::Local::<v8::Array>::try_from(args.get(1)) else {
        throw_storage_error(scope, "put", "entries must be an array");
        return;
    };
    let mut serialized = Vec::with_capacity(entries.length() as usize);
    for index in 0..entries.length() {
        let Some(entry) = entries.get_index(scope, index) else {
            return;
        };
        let Ok(entry) = v8::Local::<v8::Array>::try_from(entry) else {
            throw_storage_error(scope, "put", "entry must be a key/value pair");
            return;
        };
        let Some(key) = entry.get_index(scope, 0) else {
            return;
        };
        let Some(value) = entry.get_index(scope, 1) else {
            return;
        };
        let Some(value) = serialize_storage_value(scope, value) else {
            return;
        };
        serialized.push((key.to_rust_string_lossy(scope), value));
    }
    if let Err(error) = storage::put_many_serialized(&cell, &serialized) {
        throw_storage_error(scope, "put", error);
    }
}

pub(super) fn op_storage_put_serialized(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    _rv: v8::ReturnValue<v8::Value>,
) {
    let cell = args.get(0).to_rust_string_lossy(scope);
    let key = args.get(1).to_rust_string_lossy(scope);
    let Some(bytes) = view_bytes(args.get(2)) else {
        throw_storage_error(scope, "put", "serialized row must be bytes");
        return;
    };
    if let Err(error) = storage::put_serialized(&cell, &key, &bytes) {
        throw_storage_error(scope, "put", error);
    }
}

pub(super) fn op_storage_queue_put_serialized(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    _rv: v8::ReturnValue<v8::Value>,
) {
    let cell = args.get(0).to_rust_string_lossy(scope);
    let key = args.get(1).to_rust_string_lossy(scope);
    let Some(bytes) = view_bytes(args.get(2)) else {
        throw_storage_error(scope, "put", "serialized row must be bytes");
        return;
    };
    queue_serialized_puts(scope, cell, vec![(key, bytes)]);
}

pub(super) fn actor_runtime_state(scope: &mut v8::PinScope) -> Arc<ActorRuntimeState> {
    scope
        .get_slot::<Arc<ActorRuntimeState>>()
        .expect("actor runtime state slot")
        .clone()
}

fn queue_serialized_puts(scope: &mut v8::PinScope, cell: String, entries: Vec<(String, Vec<u8>)>) {
    actor_runtime_state(scope)
        .pending_puts
        .lock()
        .expect("pending puts lock poisoned")
        .entry(cell)
        .or_default()
        .extend(entries);
}

pub(super) fn op_storage_queue_put(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    _rv: v8::ReturnValue<v8::Value>,
) {
    let cell = args.get(0).to_rust_string_lossy(scope);
    let key = args.get(1).to_rust_string_lossy(scope);
    let Some(value) = serialize_storage_value(scope, args.get(2)) else {
        return;
    };
    queue_serialized_puts(scope, cell, vec![(key, value)]);
}

pub(super) fn op_storage_queue_put_many(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    _rv: v8::ReturnValue<v8::Value>,
) {
    let cell = args.get(0).to_rust_string_lossy(scope);
    let Ok(entries) = v8::Local::<v8::Array>::try_from(args.get(1)) else {
        throw_storage_error(scope, "put", "entries must be an array");
        return;
    };
    let mut serialized = Vec::with_capacity(entries.length() as usize);
    for index in 0..entries.length() {
        let Some(entry) = entries.get_index(scope, index) else {
            return;
        };
        let Ok(entry) = v8::Local::<v8::Array>::try_from(entry) else {
            throw_storage_error(scope, "put", "entry must be a key/value pair");
            return;
        };
        let Some(key) = entry.get_index(scope, 0) else {
            return;
        };
        let Some(value) = entry.get_index(scope, 1) else {
            return;
        };
        let Some(value) = serialize_storage_value(scope, value) else {
            return;
        };
        serialized.push((key.to_rust_string_lossy(scope), value));
    }
    queue_serialized_puts(scope, cell, serialized);
}

pub(super) fn op_storage_flush_pending_puts(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    _rv: v8::ReturnValue<v8::Value>,
) {
    let cell = args.get(0).to_rust_string_lossy(scope);
    if let Err(error) = flush_pending_puts(scope, &cell) {
        throw_storage_error(scope, "put", error);
    }
}

fn flush_pending_puts(scope: &mut v8::PinScope, cell: &str) -> Result<(), String> {
    let entries = actor_runtime_state(scope)
        .pending_puts
        .lock()
        .expect("pending puts lock poisoned")
        .remove(cell)
        .unwrap_or_default();
    if entries.is_empty() {
        return Ok(());
    }
    storage::put_many_serialized(cell, &entries).map_err(|error| error.to_string())
}

pub(super) fn op_storage_sync(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let cell = args.get(0).to_rust_string_lossy(scope);
    if GATE_TX.get().is_none() {
        throw_storage_error(scope, "sync", "this process has no output-gate channel");
        return;
    }
    let context = event_context(scope);
    let Some(frame) = current_cell_event(&context) else {
        throw_storage_error(scope, "sync", format!("{cell} has no running cell event"));
        return;
    };
    let event_cell = frame.storage;
    if event_cell != cell {
        throw_storage_error(
            scope,
            "sync",
            format!("{cell} is not the running event's cell"),
        );
        return;
    }
    let sample = match storage::sync_sample(&cell) {
        Ok(Some(sample)) => sample,
        Ok(None) => return throw_storage_error(scope, "sync", format!("{cell} is not resident")),
        Err(error) => return throw_storage_error(scope, "sync", error.to_string()),
    };
    if sample.in_transaction {
        throw_storage_error(
            scope,
            "sync",
            format!(
                "{cell} has an open transaction; its writes are not committed, so no \
                 durability proof can cover them. Call sync() after the transaction commits"
            ),
        );
        return;
    }
    let gate = match frame.root {
        Some(root) => match storage::sql_critical_error(&cell) {
            Some(error) => EgressGate::Unpersisted(error),
            None => EgressGate::Facet(
                Box::new(EgressGate::Wrote(
                    root.cell,
                    cellobjects_engine_logic::Channel::Sync, // SHIELD
                    root.position,
                    Some(root.epoch),
                    context.host_request(), // SHIELD
                )),
                root.stream,
                root.epoch,
            ),
        },
        None => {
            storage::proof_asked(&cell); // SHIELD
            EgressGate::Wrote( // SHIELD
                cell.clone(),
                cellobjects_engine_logic::Channel::Sync, // SHIELD
                sample.position,
                Some(sample.epoch),
                context.host_request(), // SHIELD
            ) // SHIELD
        } // SHIELD
    };
    let id = asyncrt::enqueue(async move {
        egress_gate_verdict(gate)
            .await
            .map_err(|refusal| format!("storage.sync: {cell}: {refusal}"))?;
        Ok(String::new())
    });
    rv.set(promise_for(scope, id));
}

pub(super) fn op_storage_cancel_pending_puts(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    _rv: v8::ReturnValue<v8::Value>,
) {
    let cell = args.get(0).to_rust_string_lossy(scope);
    actor_runtime_state(scope)
        .pending_puts
        .lock()
        .expect("pending puts lock poisoned")
        .remove(&cell);
}

pub(super) fn op_sql_ingest(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let cell = args.get(0).to_rust_string_lossy(scope);
    let input = args.get(1).to_rust_string_lossy(scope);
    let out = match storage::sql_ingest(&cell, &input) {
        Ok((remainder, rows_written, statement_count)) => serde_json::json!({
            "remainder": remainder,
            "rowsWritten": rows_written,
            "statementCount": statement_count,
        }),
        Err(error) => serde_json::json!({ "error": error }),
    };
    rv.set(v8::String::new(scope, &out.to_string()).unwrap().into());
}
fn cursor_trace_pattern(query: &str) -> Option<usize> { // SHIELD
    static PATTERNS: std::sync::OnceLock<Vec<String>> = std::sync::OnceLock::new(); // SHIELD
    PATTERNS // SHIELD
        .get_or_init(|| {
            std::env::var("CELLOBJECTS_TRACE_CURSOR_PATTERNS") // SHIELD
                .unwrap_or_default()
                .lines()
                .filter(|pattern| !pattern.is_empty()) // SHIELD
                .map(str::to_owned)
                .collect()
        })
        .iter()
        .position(|pattern| query.contains(pattern.as_str())) // SHIELD
}

pub(super) fn op_sql_cursor_start(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let cell = args.get(0).to_rust_string_lossy(scope);
    let query = args.get(1).to_rust_string_lossy(scope);
    let timing_started = (tracing::enabled!(target: "queue_timing", tracing::Level::DEBUG)
        && cell
            .split_once(':')
            .is_some_and(|(class, _)| class == crate::reserved::QUEUE_CLASS)) // SHIELD
    .then(crate::asyncrt::mono_us);
    let json_binds: Vec<serde_json::Value> =
        match serde_json::from_str(&args.get(2).to_rust_string_lossy(scope)) {
            Ok(binds) => binds,
            Err(error) => {
                return loader_throw(
                    scope,
                    &format!("sql: the bind payload is not a JSON array: {error}"),
                )
            }
        };
    let mut binds: Vec<rusqlite::types::Value> =
        json_binds.iter().map(storage::json_to_sql).collect();
    if !args.get(3).is_undefined() {
        let Ok(entries) = v8::Local::<v8::Array>::try_from(args.get(3)) else {
            return loader_throw(scope, "sql: byte bindings must be an array");
        };
        if entries.length() as usize > binds.len() {
            return loader_throw(scope, "sql: there are more byte bindings than placeholders");
        }
        let mut occupied = HashSet::with_capacity(entries.length() as usize);
        for entry_offset in 0..entries.length() {
            let Some(entry) = entries.get_index(scope, entry_offset) else {
                return;
            };
            let Ok(entry) = v8::Local::<v8::Array>::try_from(entry) else {
                return loader_throw(scope, "sql: each byte binding must be an index/view pair");
            };
            if entry.length() != 2 {
                return loader_throw(scope, "sql: each byte binding must be an index/view pair");
            }
            let Some(index_value) = entry.get_index(scope, 0) else {
                return;
            };
            if !index_value.is_number() {
                return loader_throw(scope, "sql: a byte binding index must be an integer");
            }
            let Some(index_number) = index_value.number_value(scope) else {
                return;
            };
            if !index_number.is_finite()
                || index_number < 0.0
                || index_number.fract() != 0.0
                || index_number >= binds.len() as f64
            {
                return loader_throw(scope, "sql: a byte binding index is out of range");
            }
            let index = index_number as usize;
            if !occupied.insert(index) {
                return loader_throw(scope, "sql: a byte binding index is duplicated");
            }
            if !json_binds[index].is_null() {
                return loader_throw(scope, "sql: a byte binding requires a null placeholder");
            }
            let Some(value) = entry.get_index(scope, 1) else {
                return;
            };
            let Ok(view) = v8::Local::<v8::ArrayBufferView>::try_from(value) else {
                return loader_throw(scope, "sql: a byte binding value must be a readable view");
            };
            let Some(buffer) = view.buffer(scope) else {
                return loader_throw(scope, "sql: a byte binding value must be a readable view");
            };
            if buffer.was_detached() {
                return loader_throw(scope, "sql: a byte binding value must be a readable view");
            }
            let mut bytes = vec![0; view.byte_length()];
            if view.copy_contents(&mut bytes) != bytes.len() {
                return loader_throw(scope, "sql: a byte binding value must be a readable view");
            }
            binds[index] = rusqlite::types::Value::Blob(bytes);
        }
    }
    let start = crate::pool::trace_turn_scope(&cell).then(std::time::Instant::now); // SHIELD
    let result = storage::sql_cursor_start_values(&cell, &query, &binds);
    if let Some(elapsed) = start.map(|t| t.elapsed()) { // SHIELD
        let pattern = cursor_trace_pattern(&query); // SHIELD
        if let Some(pattern) = pattern { // SHIELD
            let caller = event_context(scope).host_request(); // SHIELD
            tracing::info!(target: "cotrace::js", ev = "sql.selected_cursor_start", ?caller, // SHIELD
                pattern, elapsed_us = elapsed.as_micros() as u64, ok = result.is_ok()); // SHIELD
        } // SHIELD
        static STACK_PATTERN: std::sync::OnceLock<Option<usize>> = std::sync::OnceLock::new(); // SHIELD
        let stack_pattern = STACK_PATTERN.get_or_init(|| { // SHIELD
            std::env::var("CELLOBJECTS_TRACE_CURSOR_STACK_PATTERN").ok()?.parse().ok() // SHIELD
        }); // SHIELD
        if elapsed.as_millis() >= 1 || (pattern.is_some() && pattern == *stack_pattern) { // SHIELD
            let caller = event_context(scope).host_request(); // SHIELD
            let frames = trace_stack_positions(scope); // SHIELD
            tracing::info!(target: "cotrace::js", ev = "sql.cursor_start_stack", ?caller, pattern, %frames, // SHIELD
                elapsed_us = elapsed.as_micros() as u64, ok = result.is_ok()); // SHIELD
        } // SHIELD
    } // SHIELD
    if let Some(timing_started) = timing_started {
        let statement = query
            .split_ascii_whitespace()
            .next()
            .unwrap_or("empty")
            .to_ascii_lowercase();
        tracing::debug!(
            target: "queue_timing",
            event = "queue_sql_timing",
            statement,
            total_us = crate::asyncrt::mono_us().saturating_sub(timing_started),
            ok = result.is_ok(),
            "Queue SQL statement completed"
        );
    }
    match result {
        Ok((cursor, columns, row, rows_written, reused_cached_query)) => {
            let result = v8::Object::new(scope);
            let set = |scope: &mut v8::PinScope, name: &str, value: v8::Local<v8::Value>| {
                let key = v8::String::new(scope, name).unwrap();
                result.set(scope, key.into(), value);
            };
            let cursor_id = v8::Number::new(scope, cursor as f64).into();
            set(scope, "cursorId", cursor_id);
            let names = v8::Array::new(scope, columns.len() as i32);
            for (index, name) in columns.iter().enumerate() {
                let name = v8::String::new(scope, name).unwrap();
                names.set_index(scope, index as u32, name.into());
            }
            set(scope, "columns", names.into());
            let first: v8::Local<v8::Value> = match row {
                Some(row) => sql_row_to_v8(scope, row).into(),
                None => v8::null(scope).into(),
            };
            set(scope, "row", first);
            let written = v8::Number::new(scope, rows_written as f64).into();
            set(scope, "rowsWritten", written);
            let reused = v8::Boolean::new(scope, reused_cached_query).into();
            set(scope, "reusedCachedQuery", reused);
            rv.set(result.into());
        }
        Err(error) => throw_sql_error(scope, error),
    }
}
pub(super) fn op_sql_cursor_next(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let cursor = args.get(0).integer_value(scope).unwrap_or(0).max(0) as u64;
    match storage::sql_cursor_next(cursor) {
        Ok((Some(row), _)) => rv.set(sql_row_to_v8(scope, row).into()),
        Ok((None, rows_written)) => rv.set(v8::Number::new(scope, rows_written as f64).into()),
        Err(error) => throw_sql_error(scope, error),
    }
}

fn throw_sql_error(scope: &mut v8::PinScope, error: impl std::fmt::Display) {
    let message = v8::String::new(scope, &format!("SQL error: {error}")).unwrap();
    let exception = v8::Exception::error(scope, message);
    scope.throw_exception(exception);
}

fn sql_row_to_v8<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    row: Vec<storage::SqlValue>,
) -> v8::Local<'s, v8::Array> {
    let array = v8::Array::new(scope, row.len() as i32);
    for (index, value) in row.into_iter().enumerate() {
        let value = sql_value_to_v8(scope, value);
        array.set_index(scope, index as u32, value);
    }
    array
}

fn sql_value_to_v8<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    value: storage::SqlValue,
) -> v8::Local<'s, v8::Value> {
    match value {
        storage::SqlValue::Null => v8::null(scope).into(),
        storage::SqlValue::Integer(i) => match i32::try_from(i) {
            Ok(small) => v8::Integer::new(scope, small).into(),
            Err(_) => v8::Number::new(scope, i as f64).into(),
        },
        storage::SqlValue::Real(f) => v8::Number::new(scope, f).into(),
        storage::SqlValue::Text(text) => v8::String::new(scope, &text).unwrap().into(),
        storage::SqlValue::Blob(bytes) => {
            if bytes.is_empty() {
                return v8::ArrayBuffer::new(scope, 0).into();
            }
            let store = v8::ArrayBuffer::new_backing_store_from_vec(bytes).make_shared();
            v8::ArrayBuffer::with_backing_store(scope, &store).into()
        }
    }
}
pub(super) fn op_sql_cursor_close(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    _rv: v8::ReturnValue<v8::Value>,
) {
    let cursor = args.get(0).integer_value(scope).unwrap_or(0).max(0) as u64;
    storage::sql_cursor_close(cursor);
}
pub(super) fn op_sql_database_size(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let cell = args.get(0).to_rust_string_lossy(scope);
    match storage::sql_database_size(&cell) {
        Ok(bytes) => rv.set(v8::Number::new(scope, bytes as f64).into()),
        Err(error) => throw_storage_error(scope, "sql.databaseSize", error),
    }
}
pub(super) fn op_d1_run(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let cell = args.get(0).to_rust_string_lossy(scope);
    let timing = crate::pool::trace_turn_scope(&cell) // SHIELD
        .then(|| event_context(scope).host_request()) // SHIELD
        .flatten() // SHIELD
        .map(|caller| (caller, std::time::Instant::now())); // SHIELD
    let request = args.get(1).to_rust_string_lossy(scope);
    let out = storage::d1_run_json(&cell, &request);
    rv.set(v8::String::new(scope, &out).unwrap().into());
    if let Some((caller, start)) = timing { // SHIELD
        tracing::info!(target: "cotrace::js", ev = "d1.native", caller = %caller, // SHIELD
            busy_us = start.elapsed().as_micros() as u64); // SHIELD
    }
}
pub(super) fn op_transaction_sync( // SHIELD
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    _rv: v8::ReturnValue<v8::Value>,
) {
    let cell = args.get(0).to_rust_string_lossy(scope);
    storage::transaction_sync(&cell, args.get(1).is_true()); // SHIELD
}

pub(super) fn op_storage_transaction_control(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    _rv: v8::ReturnValue<v8::Value>,
) {
    let cell = args.get(0).to_rust_string_lossy(scope);
    let action = args.get(1).to_rust_string_lossy(scope);
    let nested = args.get(2).boolean_value(scope);
    let savepoint = args.get(3).to_rust_string_lossy(scope);
    let timing_started = (tracing::enabled!(target: "queue_timing", tracing::Level::DEBUG)
        && cell
            .split_once(':')
            .is_some_and(|(class, _)| class == crate::reserved::QUEUE_CLASS)) // SHIELD
    .then(crate::asyncrt::mono_us);
    let result = flush_pending_puts(scope, &cell).and_then(|()| { // SHIELD
        let start = crate::pool::trace_turn_scope(&cell).then(std::time::Instant::now); // SHIELD
        let result = storage::transaction_control(&cell, &action, nested, &savepoint); // SHIELD
        if let Some(elapsed) = start.map(|t| t.elapsed()).filter(|t| t.as_millis() >= 10) { // SHIELD
            let frames = trace_stack_positions(scope); // SHIELD
            let caller = event_context(scope).host_request(); // SHIELD
            let action = match action.as_str() { // SHIELD
                "start" | "commit" | "rollback" | "rollback_explicit" => action.as_str(), // SHIELD
                _ => "unknown", // SHIELD
            }; // SHIELD
            tracing::info!(target: "cotrace::js", ev = "sql.transaction_stack", ?caller, action, nested, // SHIELD
                elapsed_us = elapsed.as_micros() as u64, ok = result.is_ok(), %frames); // SHIELD
        } // SHIELD
        result // SHIELD
    }); // SHIELD
    if let Some(timing_started) = timing_started {
        tracing::debug!(
            target: "queue_timing",
            event = "queue_transaction_timing",
            action,
            nested,
            total_us = crate::asyncrt::mono_us().saturating_sub(timing_started),
            ok = result.is_ok(),
            "Queue SQL transaction control completed"
        );
    }
    match result {
        Err(error) => throw_storage_error(scope, "transaction", error),
        Ok(Some(at)) if at >= 0 => announce_arm(&cell, at, current_reaction_io_context(scope)), // SHIELD
        Ok(_) => {}
    }
}
pub(super) fn op_storage_delete(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let s = args.get(0).to_rust_string_lossy(scope);
    let k = args.get(1).to_rust_string_lossy(scope);
    match storage::delete(&s, &k) {
        Ok(deleted) => rv.set(v8::Boolean::new(scope, deleted).into()),
        Err(error) => throw_storage_error(scope, "delete", error),
    }
}
pub(super) fn op_storage_delete_many(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let cell = args.get(0).to_rust_string_lossy(scope);
    let keys = match storage_string_array(scope, args.get(1)) {
        Ok(keys) => keys,
        Err(error) => {
            throw_storage_error(scope, "delete", error);
            return;
        }
    };
    match storage::delete_many(&cell, &keys) {
        Ok(deleted) => rv.set(v8::Number::new(scope, deleted as f64).into()),
        Err(error) => throw_storage_error(scope, "delete", error),
    }
}

#[derive(Default, serde::Deserialize)]
#[serde(default, rename_all = "camelCase")]
struct StorageListOptions {
    start: Option<String>,
    end: Option<String>,
    start_after: Option<String>,
    prefix: Option<String>,
    limit: Option<usize>,
    reverse: bool,
}

pub(super) fn op_storage_list(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let cell = args.get(0).to_rust_string_lossy(scope);
    let options = match serde_json::from_str::<StorageListOptions>(
        &args.get(1).to_rust_string_lossy(scope),
    ) {
        Ok(options) => options,
        Err(error) => {
            throw_storage_error(scope, "list", error);
            return;
        }
    };
    match storage::list_stored_with_options(
        &cell,
        options.start.as_deref(),
        options.end.as_deref(),
        options.start_after.as_deref(),
        options.prefix.as_deref(),
        options.limit,
        options.reverse,
    ) {
        Ok(entries) => {
            let sentinel = args.get(2);
            if let Some((map, tagged)) = storage_entries_map(scope, entries, sentinel) {
                rv.set(if tagged {
                    wrap_stored(scope, sentinel, map.into())
                } else {
                    map.into()
                });
            }
        }
        Err(error) => throw_storage_error(scope, "list", error),
    }
}

pub(super) fn op_storage_sync_list_start(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let cell = args.get(0).to_rust_string_lossy(scope);
    let options = match serde_json::from_str::<StorageListOptions>(
        &args.get(1).to_rust_string_lossy(scope),
    ) {
        Ok(options) => options,
        Err(error) => {
            throw_storage_error(scope, "kv.list", error);
            return;
        }
    };
    match storage::sync_list_start(
        &cell,
        options.start.as_deref(),
        options.end.as_deref(),
        options.start_after.as_deref(),
        options.prefix.as_deref(),
        options.limit,
        options.reverse,
    ) {
        Ok(cursor) => rv.set(v8::Number::new(scope, cursor as f64).into()),
        Err(error) => throw_storage_error(scope, "kv.list", error),
    }
}

pub(super) fn op_storage_sync_list_next(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let cursor = args.get(0).integer_value(scope).unwrap_or(0).max(0) as u64;
    match storage::sync_list_next(cursor) {
        Ok(Some((key, value))) => {
            let Some((decoded, _)) = deserialize_stored(scope, value, args.get(1)) else {
                throw_storage_error(
                    scope,
                    "kv.list",
                    format!("deserialization failed for key {key}"),
                );
                return;
            };
            let pair = v8::Array::new(scope, 2);
            let key = v8::String::new(scope, &key).unwrap();
            pair.set_index(scope, 0, key.into());
            pair.set_index(scope, 1, decoded);
            rv.set(pair.into());
        }
        Ok(None) => rv.set(v8::null(scope).into()),
        Err(error) => throw_storage_error(scope, "kv.list", error),
    }
}

struct StorageValueDelegate;

impl v8::ValueSerializerImpl for StorageValueDelegate {
    fn throw_data_clone_error(&self, scope: &mut v8::PinScope, message: v8::Local<v8::String>) {
        let exception = v8::Exception::type_error(scope, message);
        scope.throw_exception(exception);
    }
}

impl v8::ValueDeserializerImpl for StorageValueDelegate {}

#[derive(Clone)]
struct TransientCloneDelegate<'a> {
    wasm_modules: std::rc::Rc<RefCell<Vec<v8::CompiledWasmModule>>>,
    shared_buffers: std::rc::Rc<RefCell<Vec<v8::SharedRef<v8::BackingStore>>>>,
    host_object_brand: v8::Local<'a, v8::Symbol>,
    deserializers: Option<v8::Local<'a, v8::Object>>,
}

impl v8::ValueSerializerImpl for TransientCloneDelegate<'_> {
    fn throw_data_clone_error(&self, scope: &mut v8::PinScope, message: v8::Local<v8::String>) {
        let exception = v8::Exception::type_error(scope, message);
        scope.throw_exception(exception);
    }

    fn get_shared_array_buffer_id<'s>(
        &self,
        _scope: &mut v8::PinScope<'s, '_>,
        buffer: v8::Local<'s, v8::SharedArrayBuffer>,
    ) -> Option<u32> {
        let mut buffers = self.shared_buffers.borrow_mut();
        let id = u32::try_from(buffers.len()).ok()?;
        buffers.push(v8::SharedArrayBuffer::get_backing_store(&buffer));
        Some(id)
    }

    fn get_wasm_module_transfer_id(
        &self,
        _scope: &mut v8::PinScope<'_, '_>,
        module: v8::Local<v8::WasmModuleObject>,
    ) -> Option<u32> {
        let mut modules = self.wasm_modules.borrow_mut();
        let id = u32::try_from(modules.len()).ok()?;
        modules.push(module.get_compiled_module());
        Some(id)
    }

    fn has_custom_host_object(&self, _isolate: &v8::Isolate) -> bool {
        true
    }

    fn is_host_object<'s>(
        &self,
        scope: &mut v8::PinScope<'s, '_>,
        object: v8::Local<'s, v8::Object>,
    ) -> Option<bool> {
        object.has(scope, self.host_object_brand.into())
    }

    fn write_host_object<'s>(
        &self,
        scope: &mut v8::PinScope<'s, '_>,
        object: v8::Local<'s, v8::Object>,
        serializer: &dyn v8::ValueSerializerHelper,
    ) -> Option<bool> {
        let value = object.get(scope, self.host_object_brand.into())?;
        let Ok(serialize) = value.try_cast::<v8::Function>() else {
            let message = v8::String::new(scope, "Unsupported object type").unwrap();
            self.throw_data_clone_error(scope, message);
            return None;
        };
        let data = serialize.call(scope, object.into(), &[])?;
        serializer.write_uint32(u32::MAX);
        serializer.write_value(scope.get_current_context(), data)
    }
}

impl v8::ValueDeserializerImpl for TransientCloneDelegate<'_> {
    fn read_host_object<'s>(
        &self,
        scope: &mut v8::PinScope<'s, '_>,
        deserializer: &dyn v8::ValueDeserializerHelper,
    ) -> Option<v8::Local<'s, v8::Object>> {
        let mut tag = 0;
        if !deserializer.read_uint32(&mut tag) || tag != u32::MAX {
            return None;
        }
        let data = deserializer.read_value(scope.get_current_context())?;
        let object = data.to_object(scope)?;
        let key = v8::String::new(scope, "type").unwrap();
        let clone_type = object.get(scope, key.into())?;
        let revive = self.deserializers?.get(scope, clone_type)?;
        let Ok(revive) = revive.try_cast::<v8::Function>() else {
            let message = v8::String::new(scope, "Unsupported clone data type").unwrap();
            scope.throw_exception(v8::Exception::error(scope, message));
            return None;
        };
        let receiver = v8::null(scope).into();
        let allow = std::pin::pin!(v8::AllowJavascriptExecutionScope::new(scope));
        let scope = &mut allow.init();
        revive.call(scope, receiver, &[data])?.to_object(scope)
    }

    fn get_shared_array_buffer_from_id<'s>(
        &self,
        scope: &mut v8::PinScope<'s, '_>,
        id: u32,
    ) -> Option<v8::Local<'s, v8::SharedArrayBuffer>> {
        let buffers = self.shared_buffers.borrow();
        let backing_store = buffers.get(id as usize)?.clone();
        Some(v8::SharedArrayBuffer::with_backing_store(
            scope,
            &backing_store,
        ))
    }

    fn get_wasm_module_from_id<'s>(
        &self,
        scope: &mut v8::PinScope<'s, '_>,
        id: u32,
    ) -> Option<v8::Local<'s, v8::WasmModuleObject>> {
        let modules = self.wasm_modules.borrow();
        v8::WasmModuleObject::from_compiled_module(scope, modules.get(id as usize)?)
    }
}

fn serialize_storage_value(
    scope: &mut v8::PinScope,
    value: v8::Local<v8::Value>,
) -> Option<Vec<u8>> {
    let context = scope.get_current_context();
    let serializer = v8::ValueSerializer::new(scope, Box::new(StorageValueDelegate));
    serializer.write_header();
    if !serializer.write_value(context, value).unwrap_or(false) {
        return None;
    }
    let mut bytes = serializer.release();
    if bytes.starts_with(&[0xff, 0x10]) {
        bytes[1] = 0x0f;
    }
    Some(bytes)
}

pub(super) fn deserialize_storage_value<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    value: storage::StoredValue,
) -> Option<v8::Local<'s, v8::Value>> {
    match value {
        storage::StoredValue::LegacyJson(json) => {
            let json = v8::String::new(scope, &json)?;
            v8::json::parse(scope, json)
        }
        storage::StoredValue::V8(bytes) => {
            let context = scope.get_current_context();
            let deserializer =
                v8::ValueDeserializer::new(scope, Box::new(StorageValueDelegate), &bytes);
            deserializer.set_supports_legacy_wire_format(true);
            if !deserializer.read_header(context).unwrap_or(false) {
                return None;
            }
            deserializer.read_value(context)
        }
    }
}

const STORED_STUB_TAG: u8 = 0x01;

fn wrap_stored<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    sentinel: v8::Local<v8::Value>,
    value: v8::Local<v8::Value>,
) -> v8::Local<'s, v8::Value> {
    let pair = v8::Array::new(scope, 2);
    pair.set_index(scope, 0, sentinel);
    pair.set_index(scope, 1, value);
    pair.into()
}

fn deserialize_stored<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    value: storage::StoredValue,
    sentinel: v8::Local<v8::Value>,
) -> Option<(v8::Local<'s, v8::Value>, bool)> {
    match value {
        storage::StoredValue::V8(bytes) if bytes.first() == Some(&STORED_STUB_TAG) => {
            let tree =
                deserialize_storage_value(scope, storage::StoredValue::V8(bytes[1..].to_vec()))?;
            Some((wrap_stored(scope, sentinel, tree), true))
        }
        value => deserialize_storage_value(scope, value).map(|value| (value, false)),
    }
}

pub(super) fn op_sc_encode(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    if let Some(bytes) = serialize_storage_value(scope, args.get(0)) {
        rv.set(bytes_value(scope, bytes));
    }
}

pub(super) fn op_sc_decode(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let Some(bytes) = view_bytes(args.get(0)) else {
        let message = v8::String::new(scope, "__sc_decode expects bytes").unwrap();
        let exception = v8::Exception::type_error(scope, message);
        scope.throw_exception(exception);
        return;
    };
    match deserialize_storage_value(scope, storage::StoredValue::V8(bytes)) {
        Some(value) => rv.set(value),
        None => throw_storage_error(scope, "rpc", "corrupt clone payload"),
    }
}

pub(super) fn op_structured_clone(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let tc = std::pin::pin!(v8::TryCatch::new(scope));
    let scope = &mut tc.init();
    let context = scope.get_current_context();
    let Ok(host_object_brand) = args.get(1).try_cast::<v8::Symbol>() else {
        let message = v8::String::new(scope, "structured clone host brand is invalid").unwrap();
        scope.throw_exception(v8::Exception::type_error(scope, message));
        return;
    };
    let Ok(deserializers) = args.get(2).try_cast::<v8::Object>() else {
        let message = v8::String::new(scope, "structured clone deserializers are invalid").unwrap();
        scope.throw_exception(v8::Exception::type_error(scope, message));
        return;
    };
    let delegate = TransientCloneDelegate {
        wasm_modules: Default::default(),
        shared_buffers: Default::default(),
        host_object_brand,
        deserializers: None,
    };
    let bytes = {
        let serializer = v8::ValueSerializer::new(scope, Box::new(delegate.clone()));
        serializer.write_header();
        if !serializer
            .write_value(context, args.get(0))
            .unwrap_or(false)
        {
            if !scope.has_caught() {
                let message =
                    v8::String::new(scope, "structured clone serialization failed").unwrap();
                let exception = v8::Exception::type_error(scope, message);
                scope.throw_exception(exception);
            }
            scope.rethrow();
            return;
        }
        serializer.release()
    };
    let deserializer = v8::ValueDeserializer::new(
        scope,
        Box::new(TransientCloneDelegate {
            deserializers: Some(deserializers),
            ..delegate
        }),
        &bytes,
    );
    if !deserializer.read_header(context).unwrap_or(false) {
        if !scope.has_caught() {
            let message = v8::String::new(scope, "structured clone header is invalid").unwrap();
            let exception = v8::Exception::type_error(scope, message);
            scope.throw_exception(exception);
        }
        scope.rethrow();
        return;
    }
    let Some(value) = deserializer.read_value(context) else {
        if !scope.has_caught() {
            let message =
                v8::String::new(scope, "structured clone deserialization failed").unwrap();
            let exception = v8::Exception::type_error(scope, message);
            scope.throw_exception(exception);
        }
        scope.rethrow();
        return;
    };
    rv.set(value);
}

fn storage_string_array(
    scope: &mut v8::PinScope,
    value: v8::Local<v8::Value>,
) -> std::result::Result<Vec<String>, &'static str> {
    let array = v8::Local::<v8::Array>::try_from(value).map_err(|_| "keys must be an array")?;
    let mut keys = Vec::with_capacity(array.length() as usize);
    for index in 0..array.length() {
        let value = array.get_index(scope, index).ok_or("missing key")?;
        keys.push(value.to_rust_string_lossy(scope));
    }
    Ok(keys)
}

fn storage_entries_map<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    entries: Vec<(String, storage::StoredValue)>,
    sentinel: v8::Local<v8::Value>,
) -> Option<(v8::Local<'s, v8::Map>, bool)> {
    let map = v8::Map::new(scope);
    let mut any_tagged = false;
    for (key, value) in entries {
        let key = v8::String::new(scope, &key)?;
        let (value, tagged) = deserialize_stored(scope, value, sentinel)?;
        any_tagged |= tagged;
        map.set(scope, key.into(), value)?;
    }
    Some((map, any_tagged))
}

pub(super) fn throw_storage_error(
    scope: &mut v8::PinScope,
    operation: &str,
    error: impl std::fmt::Display,
) {
    let message = v8::String::new(scope, &format!("storage.{operation}: {error}")).unwrap();
    let exception = v8::Exception::error(scope, message);
    scope.throw_exception(exception);
}
pub(super) fn op_storage_delete_all(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    _rv: v8::ReturnValue<v8::Value>,
) {
    let cell = args.get(0).to_rust_string_lossy(scope);
    let delete_alarm = args.get(1).boolean_value(scope);
    if let Err(error) = storage::delete_all_with_alarm(&cell, delete_alarm) {
        let message = v8::String::new(scope, &format!("deleteAll: {error}")).unwrap();
        let exception = v8::Exception::error(scope, message);
        scope.throw_exception(exception);
    }
}
