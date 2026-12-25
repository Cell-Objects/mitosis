// Lines that end in "SHIELD" are new or changed by Reactive Technologies LLC,
// Copyright 2026. What is new in them is under the PolyForm Shield License 1.0.0
// only: see LICENSE at the top of the repository. The other lines stay under the
// licenses that NOTICE and THIRD-PARTY-NOTICES.txt name.

use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize};
use std::sync::{Arc, OnceLock}; // SHIELD

pub struct HostServices {
    domain: OnceLock<crate::asyncrt::DomainToken>,
    node_load: OnceLock<Arc<LiveLoad>>,
    websockets: crate::js::WebSocketService,
    http_streams: Arc<crate::js::HttpStreamService>,
}

impl HostServices {
    pub(crate) fn production() -> Self {
        Self {
            domain: OnceLock::new(),
            node_load: OnceLock::new(),
            websockets: crate::js::WebSocketService::default(),
            http_streams: Arc::new(crate::js::HttpStreamService::default()),
        }
    }

    pub fn set_node_load(&self, load: Arc<LiveLoad>) {
        let _ = self.node_load.set(load);
    }

    pub(crate) fn bind_domain(&self, domain: crate::asyncrt::DomainToken) {
        if let Err(candidate) = self.domain.set(domain) {
            assert!(
                self.domain
                    .get()
                    .is_some_and(|bound| bound.same_owner(&candidate)),
                "HostServices cannot belong to more than one execution domain"
            );
        }
        self.http_streams.bind_domain(
            self.domain
                .get()
                .expect("a HostServices domain was just installed")
                .clone(),
        );
    }

    pub(crate) fn domain_token(&self) -> Option<crate::asyncrt::DomainToken> {
        self.domain.get().cloned()
    }

    pub fn node_load(&self) -> Option<Arc<LiveLoad>> {
        self.node_load.get().cloned()
    }

    pub(crate) fn websockets(&self) -> &crate::js::WebSocketService {
        &self.websockets
    }

    pub(crate) fn http_streams(&self) -> Arc<crate::js::HttpStreamService> {
        if let Some(domain) = self.domain_token() {
            self.http_streams.bind_domain(domain);
        }
        self.http_streams.clone()
    }
}

pub fn node_is_shedding() -> bool {
    crate::asyncrt::services()
        .node_load()
        .is_some_and(|load| load.pressured.load(std::sync::atomic::Ordering::Relaxed))
}

#[derive(Debug, Default)]
pub struct LiveLoad {
    pub owned_cells: AtomicUsize,
    pub ownership_confirmed: AtomicBool,
    pub placement_weight: AtomicU64,
    pub resident_cells: AtomicUsize,
    pub host_websockets: AtomicUsize,
    pub pressured: AtomicBool,
    pub memory_headroom: AtomicBool,
    pub shed_cells: AtomicU64,
    pub restoring: AtomicU64,
    pub rebalance_paused: AtomicBool,
    pub draining: AtomicBool,
}
