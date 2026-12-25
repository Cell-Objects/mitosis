// Lines that end in "SHIELD" are new or changed by Reactive Technologies LLC,
// Copyright 2026. What is new in them is under the PolyForm Shield License 1.0.0
// only: see LICENSE at the top of the repository. The other lines stay under the
// licenses that NOTICE and THIRD-PARTY-NOTICES.txt name.

use crate::ltx::checksum_page; // SHIELD
use crate::{Checksum, CHECKSUM_FLAG}; // SHIELD

#[derive(Clone, Debug)]
pub(crate) struct Sums { // SHIELD
    pages: Vec<Checksum>, // SHIELD
    whole: Checksum, // SHIELD
} // SHIELD

impl Sums { // SHIELD
    pub(crate) fn new() -> Self { // SHIELD
        Self { // SHIELD
            pages: Vec::new(), // SHIELD
            whole: CHECKSUM_FLAG, // SHIELD
        } // SHIELD
    } // SHIELD

    pub(crate) fn whole(&self) -> Checksum { // SHIELD
        self.whole // SHIELD
    } // SHIELD

    pub(crate) fn differs(&self, pgno: u32, data: &[u8]) -> bool { // SHIELD
        self.at(pgno) != checksum_page(pgno, data) // SHIELD
    } // SHIELD

    pub(crate) fn len(&self) -> u32 { // SHIELD
        self.pages.len() as u32 // SHIELD
    } // SHIELD

    fn at(&self, pgno: u32) -> Checksum { // SHIELD
        self.pages.get(pgno as usize - 1).copied().unwrap_or(0) // SHIELD
    } // SHIELD

    pub(crate) fn set(&mut self, pgno: u32, data: &[u8]) { // SHIELD
        self.put(pgno, checksum_page(pgno, data)); // SHIELD
    } // SHIELD

    pub(crate) fn put(&mut self, pgno: u32, sum: Checksum) { // SHIELD
        let index = pgno as usize - 1; // SHIELD
        if index >= self.pages.len() { // SHIELD
            self.pages.resize(index + 1, 0); // SHIELD
        } // SHIELD
        let old = std::mem::replace(&mut self.pages[index], sum); // SHIELD
        self.whole = CHECKSUM_FLAG | (self.whole ^ old ^ sum); // SHIELD
    } // SHIELD

    pub(crate) fn after(&self, changed: &[(u32, Checksum)], commit: u32) -> Checksum { // SHIELD
        let mut whole = self.whole; // SHIELD
        for &(pgno, sum) in changed { // SHIELD
            whole ^= self.at(pgno) ^ sum; // SHIELD
        } // SHIELD
        for gone in self.pages.iter().skip(commit as usize) { // SHIELD
            whole ^= gone; // SHIELD
        } // SHIELD
        CHECKSUM_FLAG | whole // SHIELD
    } // SHIELD

    pub(crate) fn take(&mut self, changed: &[(u32, Checksum)], commit: u32) { // SHIELD
        for &(pgno, sum) in changed { // SHIELD
            self.put(pgno, sum); // SHIELD
        } // SHIELD
        for gone in self.pages.drain((commit as usize).min(self.pages.len())..) { // SHIELD
            self.whole = CHECKSUM_FLAG | (self.whole ^ gone); // SHIELD
        } // SHIELD
    } // SHIELD
} // SHIELD
