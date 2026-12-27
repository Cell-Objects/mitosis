// Lines that end in "SHIELD" are new or changed by Reactive Technologies LLC,
// Copyright 2026. What is new in them is under the PolyForm Shield License 1.0.0
// only: see LICENSE at the top of the repository. The other lines stay under the
// licenses that NOTICE and THIRD-PARTY-NOTICES.txt name.

use std::collections::hash_map::Entry;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use anyhow::anyhow;

use crate::js::{WorkerConfig, WorkerConfigOptions};
use crate::reserved::{RuntimeClass, SHARED_CLASSES_SCRIPT}; // SHIELD

pub type GenerationId = u64;

pub struct DeploymentGraph {
    pub primary: LoadedDeployment,
    pub cohosted: Vec<LoadedDeployment>,
}

pub struct GenerationOptions {
    pub node: String,
    pub region: String,
}

pub struct Generation {
    pub(crate) id: GenerationId,
    pub(crate) version: String,
    pub(crate) prefix: String,
    pub(crate) services: HashMap<String, crate::runtime::StatelessRuntime>,
    pub(crate) cell_configs: HashMap<String, Arc<WorkerConfig>>,
    pub(crate) cell_isolates: HashMap<String, Arc<crate::pool::Pool>>,
    opening: AtomicUsize, // SHIELD
} // SHIELD

pub(crate) struct Opening(Arc<Generation>); // SHIELD

impl Opening { // SHIELD
    pub(crate) fn new(current: &Arc<Generation>) -> Self { // SHIELD
        current.opening.fetch_add(1, Ordering::Relaxed); // SHIELD
        Self(current.clone()) // SHIELD
    } // SHIELD

    pub(crate) fn generation(&self) -> &Arc<Generation> { // SHIELD
        &self.0 // SHIELD
    } // SHIELD
} // SHIELD

impl Drop for Opening { // SHIELD
    fn drop(&mut self) {
        self.0.opening.fetch_sub(1, Ordering::Release); // SHIELD
    } // SHIELD
} // SHIELD

impl Generation {
    pub(crate) fn cell_config(&self, class: &str) -> Option<Arc<WorkerConfig>> {
        self.cell_configs.get(class).cloned()
    }

    pub(crate) fn cell_isolates(&self, script: &str) -> Option<Arc<crate::pool::Pool>> {
        self.cell_isolates.get(script).cloned()
    }

    pub(crate) fn service(&self, script: &str) -> Option<crate::runtime::StatelessRuntime> {
        self.services.get(script).cloned()
    }

    pub fn worker(&self, script: &str) -> Option<crate::runtime::StatelessRuntime> { // SHIELD
        self.service(script) // SHIELD
    } // SHIELD

    pub fn drained(&self) -> bool { // SHIELD
        self.is_drained() // SHIELD
    }

    pub(crate) fn retire(&self) {
        let several = self.services.len() > 1; // SHIELD
        for service in self.services.values() {
            service.isolates.retire_all(several); // SHIELD
        }
        for pool in self.cell_isolates.values() {
            pool.retire_all(false); // SHIELD
        }
    }

    pub(crate) fn is_drained(&self) -> bool {
        if self.opening.load(Ordering::Acquire) != 0 { // SHIELD
            return false;
        }
        let services = || self.services.values().map(|service| &service.isolates); // SHIELD
        let pools = || services().chain(self.cell_isolates.values()); // SHIELD
        if pools().all(|pool| pool.is_idle()) { // SHIELD
            services().for_each(|pool| pool.let_last_go()); // SHIELD
        } // SHIELD
        pools().all(|pool| pool.is_drained()) // SHIELD
    }

    pub(crate) fn reap_cell_pools(&self) {
        for pool in self.cell_isolates.values() {
            pool.reap_empty();
        }
    }

    pub fn cell_isolate_census(&self) -> BTreeMap<String, crate::pool::PoolCensus> { // SHIELD
        self.cell_isolates
            .iter()
            .map(|(script, pool)| (script.clone(), pool.census()))
            .collect()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct GenerationTag(pub GenerationId);
impl Generation {
    pub fn build_with( // SHIELD
        id: GenerationId,
        graph: DeploymentGraph,
        options: GenerationOptions,
        prepare: &dyn Fn(WorkerConfig) -> WorkerConfig, // SHIELD
    ) -> anyhow::Result<Self> {
        let GenerationOptions { node, region } = options;
        let DeploymentGraph { primary, cohosted } = graph;
        crate::runtime::init_engine();

        let mut queue_catalog = BTreeMap::new();
        for (script, consumers) in
            std::iter::once((&primary.script_name, &primary.options.queue_consumers)).chain(
                cohosted
                    .iter()
                    .map(|target| (&target.script_name, &target.options.queue_consumers)),
            )
        {
            for consumer in consumers {
                let registration = crate::js::QueueConsumerRegistration {
                    script: script.clone(),
                    config: consumer.clone(),
                };
                if let Some(previous) = queue_catalog.insert(consumer.queue.clone(), registration) {
                    return Err(anyhow!(
                        "queue {:?} is consumed by both {} and {}",
                        consumer.queue,
                        previous.script,
                        script
                    ));
                }
            }
        }
        let queue_catalog = queue_catalog.into_values().collect::<Vec<_>>();

        let node: Arc<str> = Arc::from(node);
        let region: Arc<str> = Arc::from(region);
        let version = primary.version.clone();
        let prefix = primary.prefix.clone();
        let mut cell_configs: HashMap<String, Arc<WorkerConfig>> = HashMap::new();
        let mut service_pools = HashMap::new();
        let mut scripts = Vec::new(); // SHIELD
        let mut shared_classes = BTreeSet::new(); // SHIELD
        let several = !cohosted.is_empty(); // SHIELD
        for (index, deployment) in std::iter::once(primary).chain(cohosted).enumerate() {
            let is_primary = index == 0;
            let LoadedDeployment {
                options,
                script_name: script,
                asset_binding,
                loader_bindings,
                d1_openers,
                services,
                crons,
                ..
            } = deployment;
            if script == SHARED_CLASSES_SCRIPT { // SHIELD
                return Err(anyhow!("a script cannot have the name {script}")); // SHIELD
            }
            let classes = options.do_classes.clone();
            let config = Arc::new(prepare( // SHIELD
                WorkerConfig::new(options)
                    .with_services(services)
                    .with_asset_binding(asset_binding)
                    .with_loaders(loader_bindings)
                    .with_d1_openers(d1_openers) // SHIELD
                    .with_crons(if is_primary { crons } else { Vec::new() })
                    .with_generation(id),
            ));
            let pool = crate::runtime::StatelessRuntime::start(
                config.clone(),
                node.clone(),
                region.clone(),
            )
            .map_err(|error| match several { // SHIELD
                true => error.context(format!("script {script}")), // SHIELD
                false => error, // SHIELD
            })?; // SHIELD
            if service_pools.insert(script.clone(), pool).is_some() {
                return Err(anyhow!("duplicate co-hosted Worker script {script}"));
            }
            scripts.push(config.clone()); // SHIELD
            for class in classes {
                if RuntimeClass::named(&class).is_some_and(RuntimeClass::is_shared) { // SHIELD
                    shared_classes.insert(class); // SHIELD
                    continue; // SHIELD
                } // SHIELD
                register_cell_class(&mut cell_configs, class, config.clone(), &|class| {
                    if is_primary {
                        anyhow!("duplicate Durable Object class {class}")
                    } else {
                        anyhow!(
                            "Durable Object class {class} is exported by more than one co-hosted script"
                        )
                    }
                })?;
            }
            if !config.crons.is_empty() {
                cell_configs.insert(
                    cellobjects_engine_logic::cron::RESERVED_CLASS.to_string(), // SHIELD
                    config, // SHIELD
                ); // SHIELD
            } // SHIELD
        } // SHIELD
        if !shared_classes.is_empty() { // SHIELD
            let classes = Vec::from_iter(shared_classes); // SHIELD
            let config = Arc::new(WorkerConfig::for_shared_classes( // SHIELD
                &scripts, // SHIELD
                classes.clone(), // SHIELD
                queue_catalog, // SHIELD
            )); // SHIELD
            cell_configs.extend(classes.into_iter().map(|class| (class, config.clone()))); // SHIELD
        } // SHIELD
        let cell_isolates: HashMap<String, Arc<crate::pool::Pool>> = cell_configs
            .values()
            .map(|config| {
                (
                    config.script_name.clone(),
                    crate::runtime::cell_pool(config.clone()),
                )
            })
            .collect();
        Ok(Generation {
            id,
            version,
            prefix,
            services: service_pools,
            cell_configs,
            cell_isolates,
            opening: AtomicUsize::new(0), // SHIELD
        })
    }
}
fn register_cell_class(
    configs: &mut HashMap<String, Arc<WorkerConfig>>,
    class: String,
    config: Arc<WorkerConfig>,
    duplicate: &dyn Fn(&str) -> anyhow::Error,
) -> anyhow::Result<()> {
    match configs.entry(class) {
        Entry::Vacant(slot) => {
            slot.insert(config);
            Ok(())
        }
        Entry::Occupied(slot) => Err(duplicate(slot.key())),
    }
}

pub struct LoadedDeployment {
    pub options: WorkerConfigOptions,
    pub script_name: String,
    pub version: String,
    pub prefix: String,
    pub asset_binding: Option<String>,
    pub loader_bindings: Vec<String>,
    pub d1_openers: Vec<String>, // SHIELD
    pub services: Vec<crate::js::ServiceBinding>, // SHIELD
    pub crons: Vec<String>,
}
