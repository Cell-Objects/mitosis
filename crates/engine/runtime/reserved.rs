// Lines that end in "SHIELD" are new or changed by Reactive Technologies LLC,
// Copyright 2026. What is new in them is under the PolyForm Shield License 1.0.0
// only: see LICENSE at the top of the repository. The other lines stay under the
// licenses that NOTICE and THIRD-PARTY-NOTICES.txt name.

pub const D1_CLASS: &str = "__D1Database";

pub const WORKFLOW_CLASS: &str = "__Workflow";

pub const KV_CLASS: &str = cellobjects_engine_logic::kv::RESERVED_CLASS; // SHIELD

pub const QUEUE_CLASS: &str = cellobjects_engine_logic::queue::RESERVED_CLASS; // SHIELD

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RuntimeClass { // SHIELD
    D1, // SHIELD
    Kv, // SHIELD
    Queue, // SHIELD
    Workflow, // SHIELD
    Cron, // SHIELD
} // SHIELD

impl RuntimeClass { // SHIELD
    pub fn named(class: &str) -> Option<Self> { // SHIELD
        match class { // SHIELD
            D1_CLASS => Some(Self::D1), // SHIELD
            KV_CLASS => Some(Self::Kv), // SHIELD
            QUEUE_CLASS => Some(Self::Queue), // SHIELD
            cellobjects_engine_logic::cron::RESERVED_CLASS => Some(Self::Cron), // SHIELD
            _ => { // SHIELD
                let rest = class.strip_prefix(WORKFLOW_CLASS)?; // SHIELD
                (rest.is_empty() || rest.starts_with('.')).then_some(Self::Workflow) // SHIELD
            } // SHIELD
        } // SHIELD
    } // SHIELD

    pub fn of(scope: &str) -> Option<Self> { // SHIELD
        Self::named(scope.split_once(':')?.0) // SHIELD
    } // SHIELD

    pub fn is_shared(self) -> bool { // SHIELD
        match self {
            Self::D1 | Self::Kv | Self::Queue => true, // SHIELD
            Self::Workflow | Self::Cron => false, // SHIELD
        } // SHIELD
    } // SHIELD

    pub fn runs(self) -> bool { // SHIELD
        match self {
            Self::Workflow | Self::Cron => true, // SHIELD
            Self::D1 | Self::Kv | Self::Queue => false, // SHIELD
        } // SHIELD
    } // SHIELD

    pub fn title(self) -> Option<&'static str> { // SHIELD
        match self { // SHIELD
            Self::D1 => Some("D1 DB"), // SHIELD
            Self::Kv => Some("KV namespace"), // SHIELD
            Self::Queue => Some("Queue"), // SHIELD
            Self::Workflow | Self::Cron => None, // SHIELD
        } // SHIELD
    } // SHIELD
} // SHIELD

pub fn workflow_class(script_name: &str) -> String {
    format!("{WORKFLOW_CLASS}.{script_name}")
}

pub const SHARED_CLASSES_SCRIPT: &str = ".runtime"; // SHIELD
