// Lines that end in "SHIELD" are new or changed by Reactive Technologies LLC,
// Copyright 2026. What is new in them is under the PolyForm Shield License 1.0.0
// only: see LICENSE at the top of the repository. The other lines stay under the
// licenses that NOTICE and THIRD-PARTY-NOTICES.txt name.

use anyhow::{anyhow, bail};

pub fn validate() -> anyhow::Result<()> {
    for name in [
        "CELLOBJECTS_HANDLER_BUDGET_S",
        "CELLOBJECTS_MAX_CELL_REQUESTS",
        "CELLOBJECTS_MAX_REQUESTS",
        "CELLOBJECTS_MAX_STATELESS_ISOLATES",
        "CELLOBJECTS_OPERATION_DEADLINE_MS",
    ] {
        positive::<u64>(name)?;
    }
    optional::<u64>("CELLOBJECTS_ADMISSION_WAIT_MS")?; // SHIELD
    stateless_refresh_s()?;
    positive::<usize>("CELLOBJECTS_MAX_DYNAMIC_WORKER_CODE_BYTES")?;
    if let Some(megabytes) = positive::<usize>("CELLOBJECTS_V8_HEAP_LIMIT_MB")? {
        if megabytes.checked_mul(1024 * 1024).is_none() {
            bail!("CELLOBJECTS_V8_HEAP_LIMIT_MB is too large: {megabytes}");
        }
    }
    Ok(())
}

pub const DEFAULT_STATELESS_REFRESH_S: u64 = 900;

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

pub fn value(name: &str) -> anyhow::Result<Option<String>> {
    match std::env::var(name) {
        Ok(value) => Ok(Some(value)),
        Err(std::env::VarError::NotPresent) => Ok(None),
        Err(error) => Err(anyhow!("read {name}: {error}")),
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
