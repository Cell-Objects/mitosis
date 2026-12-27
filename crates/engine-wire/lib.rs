#[cfg(feature = "conn")]
pub mod conn;
pub mod framing;

#[allow(clippy::large_enum_variant, clippy::doc_lazy_continuation)]
pub mod v1 {
    include!(concat!(env!("OUT_DIR"), "/cellobjects.engine.v1.rs"));
}

pub const PROTOCOL_VERSION: u32 = 25;

pub const MAX_CONSOLE_TEXT: usize = 8 * 1024;

pub fn console_record(level: v1::ConsoleLevel, text: &str, at_ms: i64) -> v1::ConsoleRecord {
    let mut end = text.len().min(MAX_CONSOLE_TEXT);
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    v1::ConsoleRecord {
        level: level as i32,
        text: text[..end].to_string(),
        at_ms,
        ..Default::default()
    }
}

pub const fn not_admitted(kind: v1::ErrorKind) -> bool {
    use v1::ErrorKind::*;
    matches!(
        kind,
        InvalidArgument
            | StaleEpoch
            | NotFound
            | CellOverloaded
            | NodeFull
            | NodePressured
            | BuildFailed
            | Unsupported
            | NotOwner
            | NotBegun
    )
}

pub const STREAM_HANDLE_ENGINE_BIT: u64 = 1 << 63;

pub const fn stream_owned_by_engine(handle: u64) -> bool {
    handle & STREAM_HANDLE_ENGINE_BIT != 0
}


