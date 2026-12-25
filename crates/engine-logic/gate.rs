// Lines that end in "SHIELD" are new or changed by Reactive Technologies LLC,
// Copyright 2026. What is new in them is under the PolyForm Shield License 1.0.0
// only: see LICENSE at the top of the repository. The other lines stay under the
// licenses that NOTICE and THIRD-PARTY-NOTICES.txt name.

use std::collections::HashMap;

pub type EventId = u64;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind { // SHIELD
    Block, // SHIELD
    Transaction, // SHIELD
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Waiting { // SHIELD
    section: EventId, // SHIELD
    kind: Kind, // SHIELD
    by: Option<EventId>, // SHIELD
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct InputGate {
    running: Vec<(EventId, Kind)>, // SHIELD
    waiting: Vec<Waiting>, // SHIELD
    around: HashMap<EventId, Option<EventId>>, // SHIELD
    work: HashMap<u64, EventId>, // SHIELD
    closing: Option<EventId>, // SHIELD
}

impl InputGate {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn is_open(&self) -> bool {
        self.running.is_empty() // SHIELD
    } // SHIELD

    pub fn is_unused(&self) -> bool { // SHIELD
        self.running.is_empty() && self.waiting.is_empty() // SHIELD
    } // SHIELD

    fn depth(&self, section: EventId) -> Option<usize> { // SHIELD
        self.running.iter().position(|(id, _)| *id == section) // SHIELD
    } // SHIELD

    fn holds(&self, outer: usize) -> Option<usize> { // SHIELD
        let transaction = |(_, kind): &(EventId, Kind)| *kind == Kind::Transaction; // SHIELD
        self.running[..outer].iter().rposition(transaction) // SHIELD
    } // SHIELD

    pub fn transaction(&self) -> Option<EventId> { // SHIELD
        self.holds(self.running.len()).map(|at| self.running[at].0) // SHIELD
    } // SHIELD

    fn live(&self, section: Option<EventId>) -> Option<EventId> { // SHIELD
        let mut section = section; // SHIELD
        while let Some(ended) = section.filter(|section| self.depth(*section).is_none()) { // SHIELD
            section = self.around.get(&ended).copied().flatten(); // SHIELD
        } // SHIELD
        section // SHIELD
    } // SHIELD

    pub fn standing(&self, section: Option<EventId>) -> Option<EventId> { // SHIELD
        self.live(section) // SHIELD
    } // SHIELD

    pub fn admits(&self, section: Option<EventId>) -> bool { // SHIELD
        let Some(holds) = self.holds(self.running.len()) else { // SHIELD
            return true; // SHIELD
        }; // SHIELD
        self.stands(section).is_some_and(|at| at >= holds) // SHIELD
    } // SHIELD

    fn stands(&self, section: Option<EventId>) -> Option<usize> { // SHIELD
        self.live(section).and_then(|section| self.depth(section)) // SHIELD
    } // SHIELD

    pub fn nests(&self, by: Option<EventId>) -> bool { // SHIELD
        self.stands(by).is_some() // SHIELD
    } // SHIELD

    pub fn enters(&self, section: Option<EventId>) -> bool { // SHIELD
        self.is_open() || (self.live(section).is_some() && self.admits(section)) // SHIELD
    } // SHIELD

    fn could_start(&self, waiting: &Waiting) -> bool { // SHIELD
        if self.closing.is_some() { // SHIELD
            return false;
        }
        match waiting.kind { // SHIELD
            Kind::Block => self.is_open(), // SHIELD
            Kind::Transaction => { // SHIELD
                self.is_open() || (self.stands(waiting.by).is_some() && self.admits(waiting.by)) // SHIELD
            } // SHIELD
        } // SHIELD
    } // SHIELD

    #[must_use] // SHIELD
    pub fn ask(&mut self, section: EventId, kind: Kind, by: Option<EventId>) -> bool { // SHIELD
        self.waiting.push(Waiting { section, kind, by }); // SHIELD
        self.start(section) // SHIELD
    } // SHIELD

    pub fn close(&mut self, section: EventId) -> Vec<EventId> { // SHIELD
        let Some(at) = self.depth(section) else { // SHIELD
            return Vec::new();
        };
        let inside: Vec<EventId> = self.running[at + 1..].iter().map(|(id, _)| *id).collect(); // SHIELD
        if inside.is_empty() { // SHIELD
            self.closing = Some(section); // SHIELD
        } // SHIELD
        inside // SHIELD
    } // SHIELD

    pub fn reopen(&mut self, section: EventId) { // SHIELD
        if self.closing == Some(section) { // SHIELD
            self.closing = None; // SHIELD
        } // SHIELD
    } // SHIELD

    pub fn is_outermost(&self, section: EventId) -> bool { // SHIELD
        self.depth(section).is_none_or(|at| at == 0) // SHIELD
    } // SHIELD

    pub fn waits(&self, section: EventId) -> bool { // SHIELD
        self.waiting // SHIELD
            .iter() // SHIELD
            .any(|waiting| waiting.section == section) // SHIELD
    } // SHIELD

    #[must_use] // SHIELD
    pub fn start(&mut self, section: EventId) -> bool { // SHIELD
        let first = self // SHIELD
            .waiting // SHIELD
            .iter() // SHIELD
            .position(|waiting| self.could_start(waiting)); // SHIELD
        let Some(at) = first.filter(|at| self.waiting[*at].section == section) else { // SHIELD
            return false;
        };
        let by = self.live(self.waiting[at].by); // SHIELD
        let started = self.waiting.remove(at); // SHIELD
        self.around.insert(section, by); // SHIELD
        self.running.push((section, started.kind)); // SHIELD
        true // SHIELD
    } // SHIELD

    #[must_use] // SHIELD
    pub fn withdraw(&mut self, section: EventId) -> bool { // SHIELD
        let before = self.waiting.len(); // SHIELD
        self.waiting.retain(|waiting| waiting.section != section); // SHIELD
        self.waiting.len() != before // SHIELD
    } // SHIELD

    #[must_use] // SHIELD
    pub fn end(&mut self, section: EventId) -> Vec<EventId> { // SHIELD
        let Some(at) = self.depth(section) else { // SHIELD
            return Vec::new();
        };
        let ended = self.running.split_off(at); // SHIELD
        if self // SHIELD
            .closing // SHIELD
            .is_some_and(|closing| ended.iter().any(|(id, _)| *id == closing)) // SHIELD
        { // SHIELD
            self.closing = None; // SHIELD
        } // SHIELD
        if self.running.is_empty() { // SHIELD
            self.around.clear(); // SHIELD
            let waiting = &self.waiting; // SHIELD
            self.work // SHIELD
                .retain(|_, section| waiting.iter().any(|one| one.section == *section)); // SHIELD
        } // SHIELD
        ended.into_iter().map(|(id, _)| id).collect() // SHIELD
    } // SHIELD

    pub fn assign(&mut self, work: u64, section: EventId) { // SHIELD
        self.work.entry(work).or_insert(section); // SHIELD
    } // SHIELD

    pub fn section_of(&self, work: u64) -> Option<EventId> { // SHIELD
        self.live(self.work.get(&work).copied()) // SHIELD
    } // SHIELD

    pub fn delivered(&mut self, work: u64) { // SHIELD
        self.work.remove(&work); // SHIELD
    } // SHIELD

    pub fn waits_for_others(&self, section: EventId) -> bool { // SHIELD
        let Some(own) = self.depth(section) else { // SHIELD
            return false;
        };
        !self.work.keys().any(|work| { // SHIELD
            let depth = self.section_of(*work).and_then(|id| self.depth(id)); // SHIELD
            depth.is_some_and(|depth| depth >= own) // SHIELD
        }) // SHIELD
    } // SHIELD
} // SHIELD
