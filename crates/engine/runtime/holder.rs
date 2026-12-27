// Lines that end in "SHIELD" are new or changed by Reactive Technologies LLC,
// Copyright 2026. What is new in them is under the PolyForm Shield License 1.0.0
// only: see LICENSE at the top of the repository. The other lines stay under the
// licenses that NOTICE and THIRD-PARTY-NOTICES.txt name.

use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::sync::Arc;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)] // SHIELD
pub(crate) struct IsolateId(u64); // SHIELD

impl Default for IsolateId { // SHIELD
    fn default() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        Self(NEXT.fetch_add(1, Ordering::Relaxed)) // SHIELD
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)] // SHIELD
pub(crate) struct Holder { // SHIELD
    isolate: IsolateId, // SHIELD
    object: u64, // SHIELD
} // SHIELD

impl Holder { // SHIELD
    pub(crate) const HOST: Self = Self { // SHIELD
        isolate: IsolateId(0), // SHIELD
        object: 0, // SHIELD
    }; // SHIELD

    pub(crate) fn isolate(isolate: IsolateId) -> Self { // SHIELD
        Self { isolate, object: 0 } // SHIELD
    } // SHIELD

    pub(crate) fn object(isolate: IsolateId, instance: u64) -> Self { // SHIELD
        Self { // SHIELD
            isolate, // SHIELD
            object: instance, // SHIELD
        } // SHIELD
    } // SHIELD

    pub(crate) fn shares_isolate(self, other: Self) -> bool { // SHIELD
        self.isolate == other.isolate // SHIELD
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)] // SHIELD
pub(crate) struct Handle<N = u64> { // SHIELD
    by: Holder, // SHIELD
    number: N, // SHIELD
} // SHIELD

impl<N> Handle<N> { // SHIELD
    pub(crate) fn new(by: Holder, number: N) -> Self { // SHIELD
        Self { by, number } // SHIELD
    } // SHIELD

} // SHIELD

impl<N: std::fmt::Display> std::fmt::Display for Handle<N> { // SHIELD
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.number.fmt(formatter) // SHIELD
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)] // SHIELD
pub(crate) struct Application(Arc<str>); // SHIELD

impl From<&str> for Application { // SHIELD
    fn from(tenant: &str) -> Self { // SHIELD
        Self(tenant.into()) // SHIELD
    } // SHIELD
} // SHIELD
