// Lines that end in "SHIELD" are new or changed by Reactive Technologies LLC,
// Copyright 2026. What is new in them is under the PolyForm Shield License 1.0.0
// only: see LICENSE at the top of the repository. The other lines stay under the
// licenses that NOTICE and THIRD-PARTY-NOTICES.txt name.

use crate::Ms;

pub const RESERVED_CLASS: &str = "__Queue";

pub const MAX_MESSAGE_BYTES: usize = 128_000;
pub const MAX_SEND_BATCH_BYTES: usize = 256_000;
pub const MAX_BATCH_MESSAGES: usize = 100;
pub const MAX_BATCH_TIMEOUT_SECONDS: u16 = 60;
pub const MAX_RETRIES: u16 = 100;
pub const MAX_CONCURRENCY: u16 = 250;
pub const MAX_DELAY_SECONDS: u32 = 86_400;

pub const DEFAULT_MAX_BATCH_SIZE: u16 = 10;
pub const DEFAULT_MAX_BATCH_TIMEOUT_SECONDS: u16 = 5;
pub const DEFAULT_MAX_RETRIES: u16 = 3;

pub const RETENTION_MS: Ms = 4 * 24 * 60 * 60 * 1000;

pub fn cell_name(queue_name: &str) -> &str {
    queue_name
}

pub fn rearm(
    now: Ms,
    batch_deadline: Option<Ms>,
    earliest_visible: Option<Ms>,
    earliest_lease_expiry: Option<Ms>,
    next_sweep: Option<Ms>,
) -> Option<Ms> {
    [
        batch_deadline,
        earliest_visible,
        earliest_lease_expiry,
        next_sweep,
    ]
    .into_iter()
    .flatten()
    .min()
    .map(|deadline| deadline.max(now))
}

pub fn retry_at(now: Ms, explicit_seconds: Option<u32>, configured_seconds: Option<u32>) -> Ms {
    let seconds = explicit_seconds.or(configured_seconds).unwrap_or(0);
    now.saturating_add(Ms::from(seconds).saturating_mul(1000))
}

pub fn exhausted(attempt: u16, max_retries: u16) -> bool {
    attempt > max_retries
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ExpiredLease {
    pub attempt: u16,
    pub action: ExpiredLeaseAction,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExpiredLeaseAction {
    RetryAt(Ms),
    Exhausted,
    DeletePurged,
}

pub fn expire_lease(
    now: Ms,
    prior_failures: u16,
    max_retries: u16,
    configured_delay_seconds: Option<u32>,
    purge_on_settle: bool,
) -> ExpiredLease {
    let attempt = prior_failures.saturating_add(1);
    let action = if purge_on_settle {
        ExpiredLeaseAction::DeletePurged
    } else if exhausted(attempt, max_retries) {
        ExpiredLeaseAction::Exhausted
    } else {
        ExpiredLeaseAction::RetryAt(retry_at(now, None, configured_delay_seconds))
    };
    ExpiredLease { attempt, action }
}

pub const REFUSAL_BASE_PAUSE_MS: Ms = 1_000; // SHIELD
pub const REFUSAL_MAX_PAUSE_MS: Ms = 30_000; // SHIELD

pub fn refusal_pause_ms(refusals: u32) -> Ms { // SHIELD
    let doublings = refusals.saturating_sub(1).min(16); // SHIELD
    (REFUSAL_BASE_PAUSE_MS << doublings).min(REFUSAL_MAX_PAUSE_MS) // SHIELD
}

pub fn lease_duration_ms(admission_wait_ms: Ms, handler_budget_ms: Ms, settle_budget_ms: Ms) -> Ms {
    admission_wait_ms
        .saturating_add(handler_budget_ms)
        .saturating_add(settle_budget_ms)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BatchRow {
    pub seq: i64,
    pub visible_at: Ms,
    pub lease_generation: u64,
    pub leased_until: Option<Ms>,
    pub purge_on_settle: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PlannedLease {
    pub seq: i64,
    pub generation: u64,
    pub reclaimed: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LeaseMember<'a> {
    pub seq: i64,
    pub message_id: &'a str,
    pub generation: u64,
}

pub fn settlement_matches(current: &[LeaseMember<'_>], submitted: &[LeaseMember<'_>]) -> bool {
    if current.is_empty() || current.len() != submitted.len() {
        return false;
    }
    if current.iter().enumerate().any(|(index, member)| {
        current[..index]
            .iter()
            .any(|prior| prior.message_id == member.message_id)
    }) {
        return false;
    }

    let mut matched = vec![false; current.len()];
    for submitted in submitted {
        let Some((index, _)) = current.iter().enumerate().find(|(index, current)| {
            !matched[*index]
                && current.message_id == submitted.message_id
                && current.seq == submitted.seq
                && current.generation == submitted.generation
        }) else {
            return false;
        };
        matched[index] = true;
    }
    true
}

pub fn can_install_lease(active_batches: usize, max_concurrency: u16) -> bool {
    active_batches < usize::from(max_concurrency)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PurgeRow {
    pub seq: i64,
    pub lease_id_present: bool,
    pub leased_until: Option<Ms>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PurgePlan {
    pub delete: Vec<i64>,
    pub mark_for_settle: Vec<i64>,
}

pub fn purge_plan(now: Ms, rows: &[PurgeRow]) -> PurgePlan {
    let mut plan = PurgePlan::default();
    for row in rows {
        if row.lease_id_present && row.leased_until.is_some_and(|until| until > now) {
            plan.mark_for_settle.push(row.seq);
        } else {
            plan.delete.push(row.seq);
        }
    }
    plan
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct BatchPlan {
    pub leases: Vec<PlannedLease>,
    pub delete_purged: Vec<i64>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PlanError {
    GenerationExhausted { seq: i64 },
}

impl std::fmt::Display for PlanError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::GenerationExhausted { seq } => {
                write!(f, "queue message {seq} exhausted its lease generation")
            }
        }
    }
}

impl std::error::Error for PlanError {}

pub fn batch_plan(
    now: Ms,
    rows: &[BatchRow],
    max_batch_size: usize,
) -> Result<BatchPlan, PlanError> {
    let mut plan = BatchPlan::default();
    for row in rows {
        let live_lease = row.leased_until.is_some_and(|until| until > now);
        if row.purge_on_settle {
            if !live_lease {
                plan.delete_purged.push(row.seq);
            }
            continue;
        }
        if plan.leases.len() >= max_batch_size || row.visible_at > now || live_lease {
            continue;
        }
        let generation = row
            .lease_generation
            .checked_add(1)
            .ok_or(PlanError::GenerationExhausted { seq: row.seq })?;
        plan.leases.push(PlannedLease {
            seq: row.seq,
            generation,
            reclaimed: row.leased_until.is_some(),
        });
    }
    Ok(plan)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct QueueConfig {
    pub max_batch_size: u16,
    pub max_batch_timeout_seconds: u16,
    pub max_retries: u16,
    pub max_concurrency: Option<u16>,
    pub delivery_delay_seconds: u32,
    pub retry_delay_seconds: Option<u32>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ConfigError {
    pub field: &'static str,
    pub message: &'static str,
}

impl std::fmt::Display for ConfigError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} {}", self.field, self.message)
    }
}

impl std::error::Error for ConfigError {}

pub fn validate_config(config: &QueueConfig) -> Result<(), ConfigError> {
    let fail = |field, message| ConfigError { field, message };
    if !(1..=MAX_BATCH_MESSAGES as u16).contains(&config.max_batch_size) {
        return Err(fail("max_batch_size", "must be between 1 and 100"));
    }
    if config.max_batch_timeout_seconds > MAX_BATCH_TIMEOUT_SECONDS {
        return Err(fail(
            "max_batch_timeout",
            "must be between 0 and 60 seconds",
        ));
    }
    if config.max_retries > MAX_RETRIES {
        return Err(fail("max_retries", "must be between 0 and 100"));
    }
    if config
        .max_concurrency
        .is_some_and(|value| !(1..=MAX_CONCURRENCY).contains(&value))
    {
        return Err(fail("max_concurrency", "must be between 1 and 250"));
    }
    if config.delivery_delay_seconds > MAX_DELAY_SECONDS {
        return Err(fail(
            "delivery_delay",
            "must be between 0 and 86400 seconds",
        ));
    }
    if config
        .retry_delay_seconds
        .is_some_and(|value| value > MAX_DELAY_SECONDS)
    {
        return Err(fail("retry_delay", "must be between 0 and 86400 seconds"));
    }
    Ok(())
}
