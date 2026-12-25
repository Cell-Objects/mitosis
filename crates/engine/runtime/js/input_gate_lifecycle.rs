use super::{InFlight, IoContext};
use crate::asyncrt;
use std::future::Future;
use std::sync::{Arc, Mutex};

pub(super) struct CrossEntryGateClaim {
    origin: Arc<IoContext>,
}

impl Drop for CrossEntryGateClaim {
    fn drop(&mut self) {
        self.origin.release_cross_entry_gate_claim();
    }
}

enum CrossEntryGateLifecycle {
    Accepting {
        active: usize,
    },
    Retired {
        outstanding: usize,
    },
}

struct ClaimsState {
    lifecycle: CrossEntryGateLifecycle,
    activity: tokio::sync::watch::Sender<usize>,
}

impl Default for ClaimsState {
    fn default() -> Self {
        let (activity, _) = tokio::sync::watch::channel(0);
        Self {
            lifecycle: CrossEntryGateLifecycle::Accepting { active: 0 },
            activity,
        }
    }
}

#[derive(Default)]
pub(super) struct CrossEntryGateClaims {
    state: Mutex<ClaimsState>,
}

impl IoContext {
    pub(super) fn claim_cross_entry_gate(self: &Arc<Self>) -> Option<CrossEntryGateClaim> {
        let mut claims = self.cross_entry_gates.state.lock().unwrap();
        let active = match &mut claims.lifecycle {
            CrossEntryGateLifecycle::Accepting { active } => {
                *active = active
                    .checked_add(1)
                    .expect("an event exhausted its cross-entry gate claims");
                *active
            }
            CrossEntryGateLifecycle::Retired { .. } => return None,
        };
        claims.activity.send_replace(active);
        drop(claims);
        Some(CrossEntryGateClaim {
            origin: Arc::clone(self),
        })
    }

    fn release_cross_entry_gate_claim(&self) {
        let mut claims = self.cross_entry_gates.state.lock().unwrap();
        let activity = match &mut claims.lifecycle {
            CrossEntryGateLifecycle::Accepting { active } => {
                *active = active
                    .checked_sub(1)
                    .expect("a cross-entry gate claim was released twice");
                *active
            }
            CrossEntryGateLifecycle::Retired { outstanding } => {
                *outstanding = outstanding
                    .checked_sub(1)
                    .expect("a retired cross-entry gate claim was released twice");
                0
            }
        };
        claims.activity.send_replace(activity);
    }

    pub(super) fn has_cross_entry_gate_claim(&self) -> bool {
        let claims = self.cross_entry_gates.state.lock().unwrap();
        matches!(
            claims.lifecycle,
            CrossEntryGateLifecycle::Accepting { active } if active > 0
        )
    }

    fn subscribe_cross_entry_gate_changes(&self) -> WaitPlan {
        let claims = self.cross_entry_gates.state.lock().unwrap();
        match claims.lifecycle {
            CrossEntryGateLifecycle::Accepting { active: 0 } => {
                WaitPlan::NoActiveClaims(claims.activity.subscribe())
            }
            CrossEntryGateLifecycle::Accepting { .. } => {
                WaitPlan::ActiveClaims(claims.activity.subscribe())
            }
            CrossEntryGateLifecycle::Retired { .. } => WaitPlan::Ordinary,
        }
    }

    fn prepare_cross_entry_gate_wait(
        &self,
        answered: bool,
        retirement_recheck: impl FnOnce() -> bool,
    ) -> PreparedWait {
        let plan = self.subscribe_cross_entry_gate_changes();
        let plan = if retirement_recheck() {
            WaitPlan::RecheckRetirement
        } else {
            plan
        };
        PreparedWait { plan, answered }
    }

    pub(super) fn retire_without_cross_entry_gate(&self) -> bool {
        let mut claims = self.cross_entry_gates.state.lock().unwrap();
        match claims.lifecycle {
            CrossEntryGateLifecycle::Accepting { active: 0 } => {
                claims.lifecycle = CrossEntryGateLifecycle::Retired { outstanding: 0 };
                true
            }
            CrossEntryGateLifecycle::Accepting { .. } => false,
            CrossEntryGateLifecycle::Retired { .. } => true,
        }
    }

    pub(super) fn force_retire_cross_entry_gates(&self) {
        let mut claims = self.cross_entry_gates.state.lock().unwrap();
        let outstanding = match claims.lifecycle {
            CrossEntryGateLifecycle::Accepting { active } => active,
            CrossEntryGateLifecycle::Retired { .. } => return,
        };
        claims.lifecycle = CrossEntryGateLifecycle::Retired { outstanding };
        claims.activity.send_replace(0);
    }
}

impl InFlight {
    pub(crate) fn prepare_cross_entry_gate_wait(&self) -> PreparedWait {
        self.context
            .prepare_cross_entry_gate_wait(self.answered(), || self.finished())
    }
}

enum WaitPlan {
    Ordinary,
    RecheckRetirement,
    NoActiveClaims(tokio::sync::watch::Receiver<usize>),
    ActiveClaims(tokio::sync::watch::Receiver<usize>),
}

#[must_use]
pub(crate) struct PreparedWait {
    plan: WaitPlan,
    answered: bool,
}

pub(crate) enum WaitOutcome<T> {
    StateChanged,
    Ordinary(T),
}

impl PreparedWait {
    pub(crate) async fn wait<T>(
        self,
        ordinary_wake: impl Future<Output = T>,
        is_idle: impl FnOnce(&T) -> bool,
    ) -> WaitOutcome<T> {
        let mut activity = match self.plan {
            WaitPlan::Ordinary => return WaitOutcome::Ordinary(ordinary_wake.await),
            WaitPlan::RecheckRetirement => return WaitOutcome::StateChanged,
            WaitPlan::NoActiveClaims(mut activity) => {
                return asyncrt::select_biased! {
                    "a cross-entry claim change wins a tie with an ordinary wake";
                    changed = activity.changed() => {
                        let _ = changed;
                        WaitOutcome::StateChanged
                    },
                    wake = ordinary_wake => WaitOutcome::Ordinary(wake),
                };
            }
            WaitPlan::ActiveClaims(activity) => activity,
        };
        let outcome = asyncrt::select! {
            wake = ordinary_wake => WaitOutcome::Ordinary(wake),
            released = activity.wait_for(|active| *active == 0) => {
                let _ = released;
                WaitOutcome::StateChanged
            },
        };
        let idle = match &outcome {
            WaitOutcome::Ordinary(wake) => is_idle(wake),
            WaitOutcome::StateChanged => false,
        };
        if idle && self.answered {
            let _ = activity.wait_for(|active| *active == 0).await;
            WaitOutcome::StateChanged
        } else {
            outcome
        }
    }
}
