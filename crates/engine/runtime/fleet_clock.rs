// Lines that end in "SHIELD" are new or changed by Reactive Technologies LLC,
// Copyright 2026. What is new in them is under the PolyForm Shield License 1.0.0
// only: see LICENSE at the top of the repository. The other lines stay under the
// licenses that NOTICE and THIRD-PARTY-NOTICES.txt name.

use std::sync::Mutex;

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Anchors { // SHIELD
    pub earliest_ms: f64, // SHIELD
    pub earliest_at: f64, // SHIELD
    pub latest_ms: f64, // SHIELD
    pub latest_at: f64, // SHIELD
    pub drift_bound: f64, // SHIELD
} // SHIELD

impl Anchors { // SHIELD
    fn without_stopwatch(&self) -> bool { // SHIELD
        self.earliest_at == 0.0 && self.latest_at == 0.0 // SHIELD
    } // SHIELD

    pub fn interval_at(&self, at: f64) -> (f64, f64) { // SHIELD
        let earliest = self.earliest_ms + (at - self.earliest_at) * (1.0 - self.drift_bound); // SHIELD
        let latest = self.latest_ms + (at - self.latest_at) / (1.0 - self.drift_bound); // SHIELD
        (earliest, latest) // SHIELD
    } // SHIELD

    pub fn middle_at(&self, at: f64) -> Option<i64> { // SHIELD
        let (earliest, latest) = self.interval_at(at); // SHIELD
        let middle = ((earliest + latest) / 2.0).floor(); // SHIELD
        (middle.is_finite() && middle.abs() < 9.0e15).then_some(middle as i64) // SHIELD
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Refused { // SHIELD
    NotFinite, // SHIELD
    Drift, // SHIELD
} // SHIELD

impl std::fmt::Display for Refused { // SHIELD
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self { // SHIELD
            Refused::NotFinite => "fleet clock anchors must be finite numbers", // SHIELD
            Refused::Drift => "fleet clock drift bound must be at least 0 and below 0.5", // SHIELD
        }) // SHIELD
    }
}

#[derive(Debug)]
pub struct Clock { // SHIELD
    anchors: Option<Anchors>, // SHIELD
    shown: i64, // SHIELD
} // SHIELD

impl Default for Clock { // SHIELD
    fn default() -> Self {
        Self::new()
    }
}

impl Clock {
    pub const fn new() -> Self {
        Self {
            anchors: None, // SHIELD
            shown: i64::MIN, // SHIELD
        } // SHIELD
    } // SHIELD

    pub fn set(&mut self, anchors: Anchors) -> Result<(), Refused> { // SHIELD
        let numbers = [ // SHIELD
            anchors.earliest_ms, // SHIELD
            anchors.earliest_at, // SHIELD
            anchors.latest_ms, // SHIELD
            anchors.latest_at, // SHIELD
            anchors.drift_bound, // SHIELD
        ]; // SHIELD
        if !numbers.iter().all(|number| number.is_finite()) { // SHIELD
            return Err(Refused::NotFinite); // SHIELD
        } // SHIELD
        if !(0.0..0.5).contains(&anchors.drift_bound) { // SHIELD
            return Err(Refused::Drift); // SHIELD
        } // SHIELD
        let anchors = (!anchors.without_stopwatch()).then_some(anchors); // SHIELD
        if self.anchors.is_none() && anchors.is_some() { // SHIELD
            self.shown = i64::MIN; // SHIELD
        } // SHIELD
        self.anchors = anchors; // SHIELD
        Ok(()) // SHIELD
    } // SHIELD

    pub fn now(&mut self, stopwatch: Option<f64>, machine: i64) -> i64 { // SHIELD
        let fleet = self // SHIELD
            .anchors // SHIELD
            .zip(stopwatch) // SHIELD
            .and_then(|(anchors, at)| anchors.middle_at(at)); // SHIELD
        let Some(fleet) = fleet else { // SHIELD
            return machine; // SHIELD
        }; // SHIELD
        self.shown = self.shown.max(fleet); // SHIELD
        self.shown // SHIELD
    } // SHIELD

    pub fn is_fleet(&self) -> bool { // SHIELD
        self.anchors.is_some() // SHIELD
    } // SHIELD
} // SHIELD

static CLOCK: Mutex<Clock> = Mutex::new(Clock::new()); // SHIELD

fn clock<T>(f: impl FnOnce(&mut Clock) -> T) -> T { // SHIELD
    f(&mut CLOCK.lock().unwrap_or_else(std::sync::PoisonError::into_inner)) // SHIELD
} // SHIELD

pub fn set(anchors: Anchors) -> Result<(), Refused> { // SHIELD
    clock(|clock| { // SHIELD
        let was_fleet = clock.is_fleet(); // SHIELD
        let result = clock.set(anchors); // SHIELD
        if result.is_ok() && was_fleet != clock.is_fleet() { // SHIELD
            tracing::info!(
                event = "fleet_clock", // SHIELD
                fleet = clock.is_fleet(), // SHIELD
                "applications' Date.now() shows {}", // SHIELD
                if clock.is_fleet() { // SHIELD
                    "the fleet's time" // SHIELD
                } else { // SHIELD
                    "the machine's clock" // SHIELD
                } // SHIELD
            ); // SHIELD
        } // SHIELD
        result // SHIELD
    }) // SHIELD
} // SHIELD

pub fn now_ms() -> i64 { // SHIELD
    let machine = crate::asyncrt::wall_ms(); // SHIELD
    let stopwatch = boottime_ms(); // SHIELD
    clock(|clock| clock.now(stopwatch, machine)) // SHIELD
}

#[cfg(target_os = "linux")]
pub fn boottime_ms() -> Option<f64> { // SHIELD
    let mut now = libc::timespec { // SHIELD
        tv_sec: 0, // SHIELD
        tv_nsec: 0, // SHIELD
    }; // SHIELD
    let read = unsafe { libc::clock_gettime(libc::CLOCK_BOOTTIME, &mut now) }; // SHIELD
    (read == 0).then(|| now.tv_sec as f64 * 1_000.0 + now.tv_nsec as f64 / 1_000_000.0) // SHIELD
}

#[cfg(not(target_os = "linux"))]
pub fn boottime_ms() -> Option<f64> { // SHIELD
    None // SHIELD
} // SHIELD
