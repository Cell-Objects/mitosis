use super::Ms;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct PublicationId {
    pub epoch: u64,
    pub sequence: u64,
}

impl std::fmt::Display for PublicationId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:016x}-{:016x}", self.epoch, self.sequence)
    }
}

impl PublicationId {
    pub fn parse(value: &str) -> Option<Self> {
        let (epoch, sequence) = value.split_once('-')?;
        if epoch.len() != 16 || sequence.len() != 16 {
            return None;
        }
        let id = Self {
            epoch: u64::from_str_radix(epoch, 16).ok()?,
            sequence: u64::from_str_radix(sequence, 16).ok()?,
        };
        (id.epoch > 0 && id.to_string() == value).then_some(id)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AlarmSource {
    pub id: PublicationId,
    pub position: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AlarmSnapshot {
    at_ms: Option<Ms>,
    source: Option<AlarmSource>,
}

impl AlarmSnapshot {
    pub fn without_wake(at_ms: Option<Ms>) -> Self {
        Self {
            at_ms,
            source: None,
        }
    }

    pub fn committed(at_ms: Option<Ms>, source: AlarmSource) -> Self {
        Self {
            at_ms,
            source: Some(source),
        }
    }

    pub fn at_ms(self) -> Option<Ms> {
        self.at_ms
    }

    pub fn source(self) -> Option<AlarmSource> {
        self.source
    }

    pub fn same_installation(self, other: Self) -> bool {
        self.at_ms == other.at_ms && self.source.map(|s| s.id) == other.source.map(|s| s.id)
    }
}

pub(crate) fn civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    (yoe + era * 400 + i64::from(m <= 2), m, d)
}

fn minute_bucket(due_ms: i64) -> String {
    let mins = due_ms.div_euclid(60_000);
    let (y, mo, d) = civil_from_days(mins.div_euclid(1440));
    let m = mins.rem_euclid(1440);
    format!("{y:04}-{mo:02}-{d:02}T{:02}:{:02}", m / 60, m % 60)
}

fn days_from_civil(y: i64, m: u32, d: u32) -> i64 {
    let y = y - i64::from(m <= 2);
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400;
    let mp = i64::from(if m > 2 { m - 3 } else { m + 9 });
    let doy = (153 * mp + 2) / 5 + i64::from(d) - 1;
    era * 146_097 + yoe * 365 + yoe / 4 - yoe / 100 + doy - 719_468
}

fn parse_minute(minute: &str) -> Option<i64> {
    if minute.len() != 16 {
        return None;
    }
    let y: i64 = minute.get(0..4)?.parse().ok()?;
    let mo: u32 = minute.get(5..7)?.parse().ok()?;
    let d: u32 = minute.get(8..10)?.parse().ok()?;
    let h: i64 = minute.get(11..13)?.parse().ok()?;
    let mi: i64 = minute.get(14..16)?.parse().ok()?;
    if minute.get(4..5)? != "-"
        || minute.get(7..8)? != "-"
        || minute.get(10..11)? != "T"
        || minute.get(13..14)? != ":"
        || !(1..=12).contains(&mo)
        || !(1..=31).contains(&d)
        || !(0..24).contains(&h)
        || !(0..60).contains(&mi)
    {
        return None;
    }
    let ms = (days_from_civil(y, mo, d) * 1440 + h * 60 + mi) * 60_000;
    (minute_bucket(ms) == minute).then_some(ms)
}

pub const ENTRY_PREFIX: &str = "wake/entries/";

pub fn entry_key(due_ms: i64, cell: &str, id: PublicationId) -> String {
    format!("{ENTRY_PREFIX}{}/{cell}/{id}", minute_bucket(due_ms))
}

pub fn migration_seed_key(cell: &str) -> String {
    format!("{ENTRY_PREFIX}1970-01-01T00:00/{cell}/migration")
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListedEntry {
    pub minute_ms: i64,
    pub cell: String,
    pub id: PublicationId,
}

pub fn parse_entry_key(key: &str) -> Option<ListedEntry> {
    let rest = key.strip_prefix(ENTRY_PREFIX)?;
    let mut parts = rest.split('/');
    let minute = parts.next()?;
    let cell = parts.next()?;
    let identity = parts.next()?;
    let id = if identity == "migration" && minute == "1970-01-01T00:00" {
        PublicationId {
            epoch: 0,
            sequence: 0,
        }
    } else {
        PublicationId::parse(identity)?
    };
    if parts.next().is_some() || !crate::cell::valid_cell_scope(cell) {
        return None;
    }
    Some(ListedEntry {
        minute_ms: parse_minute(minute)?,
        cell: cell.to_string(),
        id,
    })
}

pub fn parse_minute_prefix(prefix: &str) -> Option<i64> {
    parse_minute(prefix.strip_prefix(ENTRY_PREFIX)?.trim_end_matches('/'))
}
