// Lines that end in "SHIELD" are new or changed by Reactive Technologies LLC,
// Copyright 2026. What is new in them is under the PolyForm Shield License 1.0.0
// only: see LICENSE at the top of the repository. The other lines stay under the
// licenses that NOTICE and THIRD-PARTY-NOTICES.txt name.

use super::Ms;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct PublicationId {
    pub epoch: u64,
    pub sequence: u64,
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

    pub fn at(self, at_ms: Option<Ms>) -> Self { // SHIELD
        Self { at_ms, ..self } // SHIELD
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
