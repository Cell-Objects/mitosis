// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! Strict runtime environment parsing.
//!
//! An unset variable selects its caller's documented default. A supplied
//! variable must contain a valid value, so a typo cannot silently change the
//! configuration of a running node.

use anyhow::{anyhow, bail};

pub const DEFAULT_SHUTDOWN_TOTAL_MS: u64 = 40_000;

/// Shared by deployment assembly, managed deployment validation and serving
/// nodes. Operators must configure the same policy on all three paths.
pub fn max_asset_file_bytes() -> anyhow::Result<u64> {
    // A manifest can contain thousands of entries. Cache the policy so each
    // entry neither allocates an environment string nor observes a new limit.
    // Keep parse failures fallible for library callers that skip startup validation.
    static LIMIT: std::sync::OnceLock<Result<u64, String>> = std::sync::OnceLock::new();
    LIMIT
        .get_or_init(|| {
            positive_or("CELLOBJECTS_MAX_ASSET_FILE_BYTES", 25 * 1024 * 1024)
                .map_err(|error| error.to_string())
        })
        .as_ref()
        .copied()
        .map_err(|message| anyhow!("{message}"))
}

/// One process stop budget and the internal waits derived from it.
/// The absolute deadline also bounds progress extensions, so neither wait
/// grants time beyond the supervisor-facing process budget.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ShutdownTiming {
    pub total_ms: u64,
    pub drain_token_wait_ms: u64,
    pub drain_no_progress_ms: u64,
}

impl ShutdownTiming {
    fn from_total_ms(total_ms: u64) -> Self {
        // Preserve the 30-second token wait and 25-second no-progress window
        // at the default 40-second bound. Derive both when that bound changes:
        // independent defaults made a shorter supervisor grace fail startup.
        // Split the arithmetic so even the largest accepted u64 cannot wrap.
        let drain_token_wait_ms = (total_ms / 4) * 3 + (total_ms % 4) * 3 / 4;
        let drain_no_progress_ms = ((total_ms / 8) * 5 + (total_ms % 8) * 5 / 8).max(1);
        Self {
            total_ms,
            drain_token_wait_ms,
            drain_no_progress_ms,
        }
    }
}

/// A variable cellobjects no longer reads, and the sentence that names what an
/// operator must write instead.
///
/// The lists below enumerate the names cellobjects knows, so a name that is not on
/// one of them is never looked at and never reported. That is correct for a
/// name cellobjects never had, but wrong for one it removed: the operator set the
/// removed name on purpose, and the behaviour it bought is gone. A node whose
/// unit file still carries the name would boot clean, log nothing, and serve a
/// deployment that no longer has the binding, so the defect would surface as a
/// `TypeError` in a request handler on a node the operator believes they just
/// configured. Refusing the boot moves that failure to the moment the operator
/// can still read the unit file.
struct Removed {
    name: &'static str,
    /// What the operator must write in place of the line they delete.
    replacement: &'static str,
    /// Whether the removed reader ignored an empty value. Only a value that
    /// once changed the node is stale, so this decides whether `NAME=` is a
    /// line to delete or a line that never did anything. It is a property of
    /// the reader that went away, so each entry must state it for itself: a
    /// removed variable whose reader treated `NAME=` as meaningful sets
    /// `false`, and an operator who templated it to an empty string then still
    /// gets the refusal they need.
    empty_was_inert: bool,
}

const REMOVED: &[Removed] = &[
    Removed {
        name: "CELLOBJECTS_TEST_OTEL_SWEEP_MS",
        replacement: "remove this setting; cellobjects manages the telemetry retention cadence",
        empty_was_inert: false,
    },
    Removed {
        name: "CELLOBJECTS_OTEL_SINK",
        replacement: "set CELLOBJECTS_OTEL=1 for the fleet bucket or CELLOBJECTS_OTEL=<collector URL> for OTLP",
        empty_was_inert: false,
    },
    Removed {
        name: "CELLOBJECTS_AI_BINDING",
        replacement: "remove this setting; call the AI provider from application code",
        empty_was_inert: false,
    },
    Removed {
        name: "CELLOBJECTS_AI_URL",
        replacement: "remove this setting; call the AI provider from application code",
        empty_was_inert: false,
    },
    Removed {
        name: "CELLOBJECTS_PACED_HANDOFF",
        replacement:
            "remove this setting; cellobjects hands off ownership within CELLOBJECTS_SHUTDOWN_TOTAL_MS",
        empty_was_inert: false,
    },
    Removed {
        name: "CELLOBJECTS_LOG_GROUP_COMMIT_MS",
        replacement: "remove this setting; cellobjects uses its built-in Queue batching policy",
        empty_was_inert: false,
    },
    Removed {
        name: "CELLOBJECTS_QUEUE_PRODUCER_GROUP_MS",
        replacement: "remove this setting; cellobjects uses its built-in Queue batching policy",
        empty_was_inert: false,
    },
    Removed {
        name: "CELLOBJECTS_LOG_BUNDLE",
        replacement: "remove this setting; fleet durability uses bundled tiering",
        empty_was_inert: false,
    },
    Removed {
        name: "CELLOBJECTS_PRESENCE_SHADOW",
        replacement:
            "remove this setting; managed presence no longer compares a shadow lease report",
        empty_was_inert: false,
    },
    Removed {
        name: "CELLOBJECTS_STORAGE_PROBE",
        replacement: "remove this setting; cellobjects checks the storage contract before serving",
        empty_was_inert: false,
    },
    Removed {
        name: "CELLOBJECTS_EVICTIONS",
        replacement: "remove this setting; cellobjects uses its built-in scheduling limits",
        empty_was_inert: false,
    },
    Removed {
        name: "CELLOBJECTS_LOG_CAPTURE_WORKERS",
        replacement: "remove this setting; cellobjects uses its built-in scheduling limits",
        empty_was_inert: false,
    },
    Removed {
        name: "CELLOBJECTS_REBALANCE_BATCH_CELLS",
        replacement: "remove this setting; cellobjects uses its built-in scheduling limits",
        empty_was_inert: false,
    },
    Removed {
        name: "CELLOBJECTS_CLOUD_RESTART_ON_DEPLOY",
        replacement: "remove this setting; managed deployments are adopted in place",
        empty_was_inert: false,
    },
    Removed {
        name: "CELLOBJECTS_OUTPUT_GATE",
        replacement: "remove this setting; cellobjects always waits for durability proof",
        empty_was_inert: false,
    },
    Removed {
        name: "CELLOBJECTS_DRAIN_TOKEN_WAIT_MS",
        replacement: "set only CELLOBJECTS_SHUTDOWN_TOTAL_MS; cellobjects derives the drain-token wait",
        // Zero disabled the token wait, and an empty value failed parsing.
        empty_was_inert: false,
    },
    Removed {
        name: "CELLOBJECTS_SHUTDOWN_DRAIN_MS",
        replacement:
            "set only CELLOBJECTS_SHUTDOWN_TOTAL_MS; cellobjects derives the handoff no-progress interval",
        empty_was_inert: false,
    },
    Removed {
        name: "CELLOBJECTS_MAX_LOADED_WORKERS",
        replacement: "remove this setting; cellobjects manages Dynamic Worker admission",
        // Even an empty value failed in the old typed reader. Refuse it rather
        // than silently changing the operator's configured admission policy.
        empty_was_inert: false,
    },
    Removed {
        name: "CELLOBJECTS_WORKER_LOADER",
        replacement: "declare `worker_loaders` in the project config",
        // The reader this replaced was
        // `var("CELLOBJECTS_WORKER_LOADER").ok().filter(|name| !name.is_empty())`, so
        // an empty value never bound a loader. A deployment system that
        // templates every known name to an empty string must not lose an
        // upgrade on a node that never used the feature.
        empty_was_inert: true,
    },
    Removed {
        name: "CELLOBJECTS_VARS_FILE",
        replacement: "set `vars` in the Wrangler config, or `.dev.vars` for `cellobjects dev`",
        // The former reader used the path verbatim, so `CELLOBJECTS_VARS_FILE=`
        // selected an empty path and failed instead of doing nothing. An
        // operator must therefore delete the empty setting.
        empty_was_inert: false,
    },
];

/// The removed `CELLOBJECTS_VAR_<NAME>` family. It is a prefix and not a name, so
/// the table above cannot hold it: cellobjects never knew which names an operator
/// used. A node started with any of them would run with no override at all,
/// which reads inside a Worker as a missing secret with nothing in the log.
const REMOVED_PREFIX: (&str, &str) = (
    "CELLOBJECTS_VAR_",
    "set `vars` in the Wrangler config, or `.dev.vars` for `cellobjects dev`",
);

/// celld's own spelling. Mitosis renamed every `CELLD_*` variable to
/// `CELLOBJECTS_*`; celld and nearly every other fork still read `CELLD_*`, so
/// a celld setup keeps working unchanged: each `CELLD_<NAME>` is read as
/// `CELLOBJECTS_<NAME>`. Without this a kept setting was ignored without a
/// word: a kept `CELLD_BUCKET`, say, left the node on another bucket.
const RENAMED_PREFIX: (&str, &str) = ("CELLD_", "CELLOBJECTS_");

/// Rename each `CELLD_<NAME>` to `CELLOBJECTS_<NAME>`: set the new name when it
/// is not set, and remove the old one, so a child process (`cellobjects dev`'s
/// node, which drops or sets some settings for itself) sees only the new names
/// and no kept `CELLD_*` setting comes back in it. The same name set to two
/// different values refuses to start. It writes the process environment, so it
/// runs first in `main`, before any thread exists.
fn adopt_celld_names() -> anyhow::Result<()> {
    let (old, new) = RENAMED_PREFIX;
    let mut adopted = Vec::new();
    let variables: Vec<_> = std::env::vars_os().collect();
    for (name, value) in variables {
        let Some(rest) = name.to_str().and_then(|name| name.strip_prefix(old)) else {
            continue;
        };
        let renamed = format!("{new}{rest}");
        match std::env::var_os(&renamed) {
            None => {
                std::env::set_var(&renamed, &value);
                adopted.push(format!("{old}{rest}"));
            }
            Some(current) if current != value => {
                bail!("{old}{rest} and {renamed} are both set, to different values; remove one")
            }
            Some(_) => {}
        }
        std::env::remove_var(&name);
    }
    if !adopted.is_empty() {
        eprintln!("cellobjects: reading {} as {new}*", adopted.join(", "));
    }
    Ok(())
}

/// Validate every typed production variable before the runtime starts.
///
/// Some consumers cache a value or read it from a synchronous callback, so
/// they cannot return a configuration error at the point of use. This pass
/// makes those reads infallible without giving malformed values a default.
pub fn validate() -> anyhow::Result<()> {
    // celld's names first, so every check below sees them under the new ones.
    adopt_celld_names()?;
    // Each entry carries its own empty-value rule, because whether `NAME=` was
    // inert is a property of the reader that went away and not of removal.
    for removed in REMOVED {
        let Some(value) = std::env::var_os(removed.name) else {
            continue;
        };
        if removed.empty_was_inert && value.is_empty() {
            continue;
        }
        bail!("{} is removed; {}", removed.name, removed.replacement);
    }
    let (prefix, replacement) = REMOVED_PREFIX;
    if let Some(name) = std::env::vars_os().find_map(|(name, _)| {
        let name = name.to_string_lossy().into_owned();
        name.starts_with(prefix).then_some(name)
    }) {
        bail!("{name} is removed; {replacement}");
    }

    for name in [
        "CELLOBJECTS_CLOUD",
        "CELLOBJECTS_LTX_COMPACTION",
        "CELLOBJECTS_LTX_PAGED",
        "CELLOBJECTS_TRUST_FORWARDED_HEADERS",
        "CELLOBJECTS_UNSAFE_PUBLIC_ADVERTISE",
    ] {
        flag(name, false)?;
    }

    for name in [
        "CELLOBJECTS_ACTIVATIONS",
        "CELLOBJECTS_ALARM_SUMMARY_S",
        "CELLOBJECTS_DEPLOY_POLL_S",
        "CELLOBJECTS_FETCH_TIMEOUT_S",
        "CELLOBJECTS_HANDLER_BUDGET_S",
        "CELLOBJECTS_IDLE_EVICT_S",
        "CELLOBJECTS_LOG_PIPELINE",
        "CELLOBJECTS_LTX_COMPACTIONS",
        "CELLOBJECTS_LTX_COMPACTION_MIN_TXIDS",
        "CELLOBJECTS_LTX_DURABILITY_TIMEOUT_SECS",
        "CELLOBJECTS_MAX_CELL_REQUESTS",
        "CELLOBJECTS_MAX_ASSET_FILE_BYTES",
        "CELLOBJECTS_MAX_OUTBOUND_WEBSOCKETS",
        "CELLOBJECTS_MAX_REQUEST_BODY_BYTES",
        "CELLOBJECTS_MAX_REQUESTS",
        "CELLOBJECTS_RECOVERY_RETRY_MS",
        "CELLOBJECTS_RECOVERY_RETRIES",
        "CELLOBJECTS_MAX_STATELESS_ISOLATES",
        "CELLOBJECTS_OPERATION_DEADLINE_MS",
        "CELLOBJECTS_PLACEMENT_WEIGHT",
        "CELLOBJECTS_RELEASES",
        "CELLOBJECTS_TOKIO_THREADS",
        "CELLOBJECTS_TTL_MS",
        "CELLOBJECTS_WAKER_TICK_MS",
    ] {
        positive::<u64>(name)?;
    }

    for name in [
        "CELLOBJECTS_ADMISSION_WAIT_MS",
        "CELLOBJECTS_ALARM_RESIDENT_MS",
        "CELLOBJECTS_ASSET_CACHE_BYTES",
        "CELLOBJECTS_DEPLOY_MAX_AGE_S",
        "CELLOBJECTS_LOCAL_CACHE_MAX_BYTES",
        "CELLOBJECTS_LTX_TRUNCATE_PAGES",
        "CELLOBJECTS_LTX_RETENTION_SECS",
        "CELLOBJECTS_LOG_HEDGE_MS",
        "CELLOBJECTS_LOG_WINDOW",
        "CELLOBJECTS_LOG_WINDOW_BYTES",
        "CELLOBJECTS_MAX_RESIDENT_CELLS",
        "CELLOBJECTS_MAX_RSS_MB",
        "CELLOBJECTS_READY_FLEET_GATE_MS",
        "CELLOBJECTS_REBALANCE_INTERVAL_MS",
    ] {
        optional::<u64>(name)?;
    }

    // See `stateless_refresh_s`.
    stateless_refresh_s()?;

    shutdown_timing()?;

    positive::<usize>("CELLOBJECTS_MAX_DYNAMIC_WORKER_CODE_BYTES")?;

    if let Some(value) = optional::<u64>("CELLOBJECTS_PRESENCE_HEARTBEAT_MS")? {
        if !(50..=30_000).contains(&value) {
            bail!("CELLOBJECTS_PRESENCE_HEARTBEAT_MS must be between 50 and 30000, not {value}");
        }
    }

    if let Some(megabytes) = positive::<usize>("CELLOBJECTS_V8_HEAP_LIMIT_MB")? {
        if megabytes.checked_mul(1024 * 1024).is_none() {
            bail!("CELLOBJECTS_V8_HEAP_LIMIT_MB is too large: {megabytes}");
        }
    }

    if let Some(value) = value("CELLOBJECTS_LOG_TRANSPORT")? {
        if !matches!(value.as_str(), "http" | "stream") {
            bail!("CELLOBJECTS_LOG_TRANSPORT must be http or stream, not {value:?}");
        }
    }

    if let Some(value) = value("CELLOBJECTS_PRESSURE_OWNERSHIP")? {
        if !matches!(value.as_str(), "release" | "sticky") {
            bail!("CELLOBJECTS_PRESSURE_OWNERSHIP must be release or sticky, not {value:?}");
        }
    }
    if let Some(node) = value("CELLOBJECTS_NODE")? {
        crate::machine::validate_node_name(&node)
            .map_err(|error| anyhow!("CELLOBJECTS_NODE {error}"))?;
    }
    Ok(())
}

/// The stateless floor refresh period in
/// seconds, `CELLOBJECTS_STATELESS_REFRESH_S` (0 turns the refresh off).
pub const DEFAULT_STATELESS_REFRESH_S: u64 = 900;

/// The refresh period. Unset or EMPTY selects the default: an
/// EnvironmentFile line `CELLOBJECTS_STATELESS_REFRESH_S=` shared by every node
/// must not stop them all at their next restart. Anything else must be a
/// whole number of seconds, so a typo still refuses the boot.
pub fn stateless_refresh_s() -> anyhow::Result<u64> {
    parse_stateless_refresh_s(value("CELLOBJECTS_STATELESS_REFRESH_S")?.as_deref())
}

pub fn parse_stateless_refresh_s(value: Option<&str>) -> anyhow::Result<u64> {
    match value {
        None | Some("") => Ok(DEFAULT_STATELESS_REFRESH_S),
        Some(value) => value.parse::<u64>().map_err(|error| {
            anyhow!("CELLOBJECTS_STATELESS_REFRESH_S has invalid value {value:?}: {error}")
        }),
    }
}

/// Resolve all shutdown timing from the operator's complete process bound.
/// Token acquisition consumes at most three quarters of that bound. The
/// no-progress interval is five eighths, with a one-millisecond minimum.
/// The process deadline still caps every shutdown phase and progress reset.
pub fn shutdown_timing() -> anyhow::Result<ShutdownTiming> {
    let total_ms = positive("CELLOBJECTS_SHUTDOWN_TOTAL_MS")?.unwrap_or(DEFAULT_SHUTDOWN_TOTAL_MS);
    Ok(ShutdownTiming::from_total_ms(total_ms))
}

pub fn value(name: &str) -> anyhow::Result<Option<String>> {
    match std::env::var(name) {
        Ok(value) => Ok(Some(value)),
        Err(std::env::VarError::NotPresent) => Ok(None),
        Err(error) => Err(anyhow!("read {name}: {error}")),
    }
}

pub fn flag(name: &str, default: bool) -> anyhow::Result<bool> {
    let value = value(name)?;
    parse_flag(name, value.as_deref(), default)
}

pub fn parse_flag(name: &str, value: Option<&str>, default: bool) -> anyhow::Result<bool> {
    match value {
        None => Ok(default),
        Some("0") => Ok(false),
        Some("1") => Ok(true),
        Some(other) => bail!("{name} must be 0 or 1, not {other:?}"),
    }
}

pub fn optional<T>(name: &str) -> anyhow::Result<Option<T>>
where
    T: std::str::FromStr,
    T::Err: std::fmt::Display,
{
    parse_optional(name, value(name)?)
}

pub fn parse_optional<T>(name: &str, value: Option<String>) -> anyhow::Result<Option<T>>
where
    T: std::str::FromStr,
    T::Err: std::fmt::Display,
{
    value
        .map(|value| {
            value
                .parse::<T>()
                .map_err(|error| anyhow!("{name} has invalid value {value:?}: {error}"))
        })
        .transpose()
}

pub fn with_default<T>(name: &str, default: T) -> anyhow::Result<T>
where
    T: std::str::FromStr,
    T::Err: std::fmt::Display,
{
    Ok(optional(name)?.unwrap_or(default))
}

pub fn positive<T>(name: &str) -> anyhow::Result<Option<T>>
where
    T: std::str::FromStr + Default + PartialOrd + std::fmt::Display,
    T::Err: std::fmt::Display,
{
    parse_positive(name, value(name)?)
}

pub fn parse_positive<T>(name: &str, value: Option<String>) -> anyhow::Result<Option<T>>
where
    T: std::str::FromStr + Default + PartialOrd + std::fmt::Display,
    T::Err: std::fmt::Display,
{
    let Some(value) = parse_optional::<T>(name, value)? else {
        return Ok(None);
    };
    if value <= T::default() {
        bail!("{name} must be greater than zero, not {value}");
    }
    Ok(Some(value))
}

pub fn positive_or<T>(name: &str, default: T) -> anyhow::Result<T>
where
    T: std::str::FromStr + Default + PartialOrd + std::fmt::Display,
    T::Err: std::fmt::Display,
{
    Ok(positive(name)?.unwrap_or(default))
}

#[cfg(test)]
mod stateless_refresh_tests {
    use super::parse_stateless_refresh_s as parse;
    use super::DEFAULT_STATELESS_REFRESH_S as DEFAULT;

    #[test]
    fn unset_and_numbers() {
        assert_eq!(parse(None).unwrap(), DEFAULT);
        assert_eq!(parse(Some("60")).unwrap(), 60);
        assert_eq!(parse(Some("0")).unwrap(), 0);
        assert_eq!(parse(Some("18446744073709551615")).unwrap(), u64::MAX);
    }

    #[test]
    fn empty_means_the_default() {
        assert_eq!(parse(Some("")).unwrap(), DEFAULT);
    }

    #[test]
    fn garbage_still_refuses() {
        for bad in [
            " ",
            " 900",
            "900 ",
            "abc",
            "-1",
            "1e3",
            "9.5",
            "18446744073709551616",
            "0x10",
        ] {
            let error = parse(Some(bad)).expect_err(bad).to_string();
            assert!(error.contains("CELLOBJECTS_STATELESS_REFRESH_S"), "{error}");
        }
    }
}
