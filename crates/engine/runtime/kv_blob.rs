// Lines that end in "SHIELD" are new or changed by Reactive Technologies LLC,
// Copyright 2026. What is new in them is under the PolyForm Shield License 1.0.0
// only: see LICENSE at the top of the repository. The other lines stay under the
// licenses that NOTICE and THIRD-PARTY-NOTICES.txt name.

pub(crate) fn limits() -> serde_json::Value {
    use cellobjects_engine_logic::kv; // SHIELD
    let knobs = std::env::var("CELLOBJECTS_TEST_KV").unwrap_or_default();
    let knob = |name: &str| -> Option<String> {
        knobs.split(',').map(str::trim).find_map(|entry| {
            let rest = entry.strip_prefix(name)?;
            match rest {
                "" => Some(String::new()),
                rest => rest.strip_prefix('=').map(str::to_string),
            }
        })
    };
    let ms = |name: &str, default: i64| {
        knob(name)
            .and_then(|value| value.parse::<i64>().ok())
            .filter(|ms| *ms > 0)
            .unwrap_or(default)
    };
    serde_json::json!({
        "maxKeyBytes": kv::MAX_KEY_BYTES,
        "maxValueBytes": kv::MAX_VALUE_BYTES,
        "maxInlineValueBytes": kv::MAX_INLINE_VALUE_BYTES,
        "maxMetadataBytes": kv::MAX_METADATA_BYTES,
        "maxBulkKeys": kv::MAX_BULK_KEYS,
        "maxListLimit": kv::MAX_LIST_LIMIT,
        "sweepBatchRows": cellobjects_engine_logic::sweep::BATCH_ROWS, // SHIELD
        "minExpirationTtlMs": ms("min-ttl-ms", kv::MIN_EXPIRATION_TTL_MS),
        "blobSweepMs": ms("blob-sweep-ms", 60_000),
        "sweepDisabled": knob("no-sweep").is_some(),
        "failAfterBlobWrite": knob("fail-after-blob").is_some(),
        "raceSweepPut": knob("race-sweep-put").is_some(),
        "legacySchema": knob("legacy-schema").is_some(),
    })
}
