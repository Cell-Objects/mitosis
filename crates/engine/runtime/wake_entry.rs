// Lines that end in "SHIELD" are new or changed by Reactive Technologies LLC,
// Copyright 2026. What is new in them is under the PolyForm Shield License 1.0.0
// only: see LICENSE at the top of the repository. The other lines stay under the
// licenses that NOTICE and THIRD-PARTY-NOTICES.txt name.

use std::sync::Arc;
use std::sync::OnceLock;

pub type ArmCallback = Arc< // SHIELD
    dyn Fn( // SHIELD
            &str, // SHIELD
            cellobjects_engine_logic::wake::AlarmSnapshot, // SHIELD
            Option<crate::engine_api::RequestId>, // SHIELD
        ) + Send // SHIELD
        + Sync, // SHIELD
>; // SHIELD

static ARM_CALLBACK: OnceLock<ArmCallback> = OnceLock::new(); // SHIELD

pub fn set_arm_callback(callback: ArmCallback) { // SHIELD
    let _ = ARM_CALLBACK.set(callback); // SHIELD
} // SHIELD

pub(crate) fn arm_through_host( // SHIELD
    cell: &str, // SHIELD
    alarm: cellobjects_engine_logic::wake::AlarmSnapshot, // SHIELD
    request: Option<crate::engine_api::RequestId>, // SHIELD
) { // SHIELD
    let Some(callback) = ARM_CALLBACK.get() else { // SHIELD
        return; // SHIELD
    }; // SHIELD
    if alarm.at_ms().is_some() && alarm.source().is_some() { // SHIELD
        callback(cell, alarm, request); // SHIELD
    } // SHIELD
} // SHIELD
