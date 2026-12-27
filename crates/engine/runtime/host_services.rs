// Lines that end in "SHIELD" are new or changed by Reactive Technologies LLC,
// Copyright 2026. What is new in them is under the PolyForm Shield License 1.0.0
// only: see LICENSE at the top of the repository. The other lines stay under the
// licenses that NOTICE and THIRD-PARTY-NOTICES.txt name.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock}; // SHIELD

pub struct HostServices {
    domain: OnceLock<crate::asyncrt::DomainToken>,
    shedding: AtomicBool, // SHIELD
    websockets: crate::js::WebSocketService,
    http_streams: Arc<crate::js::HttpStreamService>,
}

impl HostServices {
    pub(crate) fn production() -> Self {
        Self {
            domain: OnceLock::new(),
            shedding: AtomicBool::new(false), // SHIELD
            websockets: crate::js::WebSocketService::default(),
            http_streams: Arc::new(crate::js::HttpStreamService::default()),
        }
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
    crate::asyncrt::services().shedding.load(Ordering::Relaxed) // SHIELD
} // SHIELD

pub fn set_node_shedding(shedding: bool) -> bool { // SHIELD
    crate::asyncrt::services()
        .shedding
        .swap(shedding, Ordering::Relaxed) // SHIELD
} // SHIELD
