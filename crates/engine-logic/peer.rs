pub type Ms = u64;

pub fn valid_identity(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 128
        && !matches!(id, "." | "..")
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.'))
}

pub fn within_clock_window(now: Ms, timestamp: Ms, window: Ms) -> bool {
    now.abs_diff(timestamp) <= window
}

pub fn replay_entry_expired(now: Ms, seen_ms: Ms, retention: Ms) -> bool {
    now.saturating_sub(seen_ms) > retention
}
