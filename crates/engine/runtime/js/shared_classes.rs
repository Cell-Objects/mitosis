// Lines that end in "SHIELD" are new or changed by Reactive Technologies LLC,
// Copyright 2026. What is new in them is under the PolyForm Shield License 1.0.0
// only: see LICENSE at the top of the repository. The other lines stay under the
// licenses that NOTICE and THIRD-PARTY-NOTICES.txt name.

use std::sync::Arc;

use super::Compat; // SHIELD
use super::EgressPolicy; // SHIELD
use super::QueueConsumerRegistration; // SHIELD
use super::ResourceLimits; // SHIELD
use super::WorkerConfig; // SHIELD
use super::ENTRY_MODULE_NAME; // SHIELD
use crate::reserved::SHARED_CLASSES_SCRIPT; // SHIELD

const SRC: &str = "export default { fetch() { throw new Error('this isolate has no Worker'); } };"; // SHIELD

impl WorkerConfig {
    pub(crate) fn for_shared_classes( // SHIELD
        scripts: &[Arc<WorkerConfig>], // SHIELD
        classes: Vec<String>, // SHIELD
        queue_consumers: Vec<QueueConsumerRegistration>, // SHIELD
    ) -> Self { // SHIELD
        let primary = &scripts[0]; // SHIELD
        Self { // SHIELD
            do_classes: classes, // SHIELD
            tenant: primary.tenant.clone(), // SHIELD
            application: primary.application.clone(), // SHIELD
            generation: primary.generation, // SHIELD
            node: primary.node.clone(), // SHIELD
            queue_consumers,
            compat: Compat { // SHIELD
                sqlite_vec: scripts.iter().any(|script| script.compat.sqlite_vec), // SHIELD
                delete_all_deletes_alarm: false, // SHIELD
                js_rpc: false, // SHIELD
                fetcher_get_put_delete: false, // SHIELD
                websocket_standard_binary_type: false, // SHIELD
                queue_json_messages: false, // SHIELD
                rpc_params_dup_stubs: false, // SHIELD
            }, // SHIELD
            resource_limits: Some(ResourceLimits { // SHIELD
                cpu_ms: scripts // SHIELD
                    .iter() // SHIELD
                    .filter_map(|script| script.resource_limits?.cpu_ms) // SHIELD
                    .max(), // SHIELD
                sub_requests: None, // SHIELD
            }), // SHIELD

            script_name: SHARED_CLASSES_SCRIPT.to_string(), // SHIELD
            src: SRC.to_string(), // SHIELD
            main_module_name: ENTRY_MODULE_NAME.to_string(),
            grants: None, // SHIELD
            app_waits: crate::AppWaits::default(), // SHIELD
            egress: EgressPolicy::Channel, // SHIELD

            declares_queue_consumer: false, // SHIELD
            modules: Vec::new(),
            imports: Default::default(), // SHIELD
            main_bytecode: Default::default(), // SHIELD
            module_bytecode: Vec::new(), // SHIELD
            start_optional: false, // SHIELD
            bindings: Vec::new(),
            r2_bindings: Vec::new(),
            d1_bindings: Vec::new(),
            kv_bindings: Vec::new(),
            queue_bindings: Vec::new(),
            workflow_bindings: Vec::new(),
            vars: Vec::new(),
            services: Vec::new(),
            asset_binding: None,
            loader_bindings: Vec::new(),
            d1_openers: Vec::new(), // SHIELD
            loader_env: None,
            crons: Vec::new(),
            tail_reporting: false,
        }
    }
}
