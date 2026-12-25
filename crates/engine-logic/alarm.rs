use crate::Ms;

const RETRY_CEILING: i64 = 6;
const BACKOFF_BASE_MS: Ms = 2_000;
const MAX_BACKOFF_SHIFT: i64 = 6;

pub fn alarm_retry(
    now_ms: Ms,
    retry: i64,
    counted_retry: i64,
    counts_against_limit: bool,
) -> Option<Ms> {
    if counts_against_limit && counted_retry >= RETRY_CEILING {
        None
    } else {
        let shift = retry.clamp(0, MAX_BACKOFF_SHIFT) as u32;
        let at_ms = now_ms.saturating_add(BACKOFF_BASE_MS * (1_i64 << shift));
        Some(at_ms)
    }
}
