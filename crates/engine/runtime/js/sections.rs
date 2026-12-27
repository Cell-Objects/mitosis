// Lines that end in "SHIELD" are new or changed by Reactive Technologies LLC,
// Copyright 2026. What is new in them is under the PolyForm Shield License 1.0.0
// only: see LICENSE at the top of the repository. The other lines stay under the
// licenses that NOTICE and THIRD-PARTY-NOTICES.txt name.

use super::cell_gates; // SHIELD
use super::gate_engagement; // SHIELD
use super::gate_waiters; // SHIELD
use super::GateEngagement; // SHIELD
use super::GateHolder; // SHIELD
use super::GateOutcome; // SHIELD
use super::GateWake; // SHIELD
use super::InFlight; // SHIELD
use super::IoContext; // SHIELD
use super::Op; // SHIELD
use super::GATE_ENGAGEMENTS; // SHIELD
use crate::asyncrt;
use cellobjects_engine_logic::gate::EventId; // SHIELD
use std::cell::RefCell;
use std::sync::atomic::Ordering;
use std::sync::Arc;

thread_local! {
    static TURN: RefCell<Option<(String, EventId)>> = const { RefCell::new(None) }; // SHIELD
}

pub(super) struct SectionTurn(()); // SHIELD

pub(super) fn outside<R>(f: impl FnOnce() -> R) -> R { // SHIELD
    let section = TURN.with(|turn| turn.borrow_mut().take()); // SHIELD
    let result = f(); // SHIELD
    TURN.with(|turn| *turn.borrow_mut() = section); // SHIELD
    result // SHIELD
} // SHIELD

impl SectionTurn { // SHIELD
    fn enter(cell: Option<&str>, section: Option<EventId>) -> Self { // SHIELD
        let section = cell.zip(section).map(|(cell, section)| (cell.to_string(), section)); // SHIELD
        TURN.with(|turn| *turn.borrow_mut() = section); // SHIELD
        Self(()) // SHIELD
    } // SHIELD
} // SHIELD

impl Drop for SectionTurn { // SHIELD
    fn drop(&mut self) {
        TURN.with(|turn| turn.borrow_mut().take()); // SHIELD
    } // SHIELD
} // SHIELD

pub(super) fn enter(cell: &str, section: Option<EventId>) -> SectionTurn { // SHIELD
    let section = section.and_then(|section| { // SHIELD
        let gates = cell_gates().lock().unwrap();
        gates.get(cell)?.gate.standing(Some(section)) // SHIELD
    }); // SHIELD
    SectionTurn::enter(Some(cell), section) // SHIELD
} // SHIELD

pub(super) fn entered( // SHIELD
    cell: &str, // SHIELD
    sections: &[(String, EventId)], // SHIELD
    made_in: Option<EventId>, // SHIELD
) -> Option<EventId> { // SHIELD
    let gates = cell_gates().lock().unwrap();
    let gate = &gates.get(cell)?.gate; // SHIELD
    let of_cell = sections.iter().rev().filter(|(of, _)| of == cell); // SHIELD
    let mut sections = of_cell.map(|(_, section)| *section).chain(made_in); // SHIELD
    sections.find_map(|section| gate.standing(Some(section))) // SHIELD
} // SHIELD

pub(super) fn turn_section(cell: &str) -> Option<EventId> { // SHIELD
    TURN.with(|turn| { // SHIELD
        turn.borrow() // SHIELD
            .as_ref() // SHIELD
            .filter(|(turn_cell, _)| turn_cell == cell) // SHIELD
            .map(|(_, section)| *section) // SHIELD
    }) // SHIELD
} // SHIELD

pub(super) fn assign(op: u64, lifetime: asyncrt::OpLifetime, cell: Option<&str>) { // SHIELD
    if lifetime == asyncrt::OpLifetime::FacetEvent { // SHIELD
        return; // SHIELD
    } // SHIELD
    let Some((cell, section)) = cell.and_then(|cell| Some((cell, turn_section(cell)?))) else { // SHIELD
        return;
    };
    if let Some(gate) = cell_gates().lock().unwrap().get_mut(cell) { // SHIELD
        gate.gate.assign(op, section); // SHIELD
    } // SHIELD
} // SHIELD

pub(super) fn assign_in_block(op: u64, cell: &str, driver: u64) { // SHIELD
    if let Some(gate) = cell_gates().lock().unwrap().get_mut(cell) { // SHIELD
        let driven = |(section, holder): (&EventId, &GateHolder)| { // SHIELD
            (holder.owner == Some(driver)).then_some(*section) // SHIELD
        }; // SHIELD
        if let Some(section) = gate.holders.iter().filter_map(driven).max() { // SHIELD
            gate.gate.assign(op, section); // SHIELD
        } // SHIELD
    } // SHIELD
} // SHIELD

pub(super) fn assign_start(op: u64, cell: &str, section: EventId) { // SHIELD
    if let Some(gate) = cell_gates().lock().unwrap().get_mut(cell) { // SHIELD
        gate.gate.assign(op, section); // SHIELD
    } // SHIELD
} // SHIELD

pub(super) enum Delivery { // SHIELD
    Now(SectionTurn, OpResult), // SHIELD
    Held(Op), // SHIELD
} // SHIELD

type OpResult = Result<asyncrt::OpOut, String>; // SHIELD

pub(super) fn deliver(entry: &InFlight, op: u64, result: OpResult) -> Delivery { // SHIELD
    let of_no_section = || SectionTurn::enter(None, None); // SHIELD
    if GATE_ENGAGEMENTS.load(Ordering::Relaxed) == 0 {
        return Delivery::Now(of_no_section(), result); // SHIELD
    } // SHIELD
    let Some(cell) = entry.scope.as_deref() else { // SHIELD
        return Delivery::Now(of_no_section(), result); // SHIELD
    };
    let mut gates = cell_gates().lock().unwrap();
    let Some(gate) = gates.get_mut(cell) else {
        return Delivery::Now(of_no_section(), result); // SHIELD
    }; // SHIELD
    let section = gate.gate.section_of(op); // SHIELD
    if gate.gate.admits(section) { // SHIELD
        gate.gate.delivered(op); // SHIELD
        return Delivery::Now(SectionTurn::enter(Some(cell), section), result); // SHIELD
    } // SHIELD
    let running = gate.gate.transaction(); // SHIELD
    let ended = wait(cell); // SHIELD
    drop(gates);
    tracing::info!(target: "cotrace::cell", ev = "cell.section.held", cell, op, ?running, belongs_to = ?section); // SHIELD
    let context = Arc::downgrade(&entry.context); // SHIELD
    let cell = cell.to_string();
    let held = async move { // SHIELD
        if let (Ok(Err(failure)), Some(context)) = (ended.await, context.upgrade()) { // SHIELD
            let cut = context // SHIELD
                .instance // SHIELD
                .as_ref() // SHIELD
                .is_some_and(|instance| instance.cut().is_some()); // SHIELD
            if !cut && gate_engagement(Some(&cell), &context) != GateEngagement::Holds { // SHIELD
                context.object_was_reset(failure.to_string()); // SHIELD
            } // SHIELD
        } // SHIELD
        result // SHIELD
    }; // SHIELD
    Delivery::Held((op, Box::pin(held))) // SHIELD
} // SHIELD

fn wait(cell: &str) -> tokio::sync::oneshot::Receiver<GateOutcome> { // SHIELD
    let (wake, ended): (GateWake, _) = tokio::sync::oneshot::channel(); // SHIELD
    gate_waiters()
        .lock()
        .unwrap()
        .entry(cell.to_string())
        .or_default()
        .push(wake);
    ended
}

pub(crate) fn transaction_runs(cell: &str) -> bool { // SHIELD
    let gates = cell_gates().lock().unwrap();
    gates.get(cell).is_some_and(|gate| gate.gate.transaction().is_some()) // SHIELD
} // SHIELD

pub(super) fn nests(cell: &str, by: Option<EventId>) -> bool { // SHIELD
    let gates = cell_gates().lock().unwrap();
    gates.get(cell).is_some_and(|gate| gate.gate.nests(by)) // SHIELD
} // SHIELD

pub(super) fn stands(cell: &str, entered: Option<EventId>) -> bool { // SHIELD
    nests(cell, by(cell, entered)) // SHIELD
} // SHIELD

pub(super) fn standing(cell: &str, entered: Option<EventId>) -> Option<EventId> { // SHIELD
    if GATE_ENGAGEMENTS.load(Ordering::Relaxed) == 0 {
        return None;
    }
    let by = by(cell, entered)?; // SHIELD
    let gates = cell_gates().lock().unwrap();
    gates
        .get(cell)
        .and_then(|gate| gate.gate.standing(Some(by))) // SHIELD
} // SHIELD

pub(super) fn by(cell: &str, entered: Option<EventId>) -> Option<EventId> { // SHIELD
    turn_section(cell).or(entered) // SHIELD
} // SHIELD

pub(super) fn waits_for_others(cell: &str, section: EventId) -> bool { // SHIELD
    let gates = cell_gates().lock().unwrap();
    gates
        .get(cell)
        .is_some_and(|gate| gate.gate.waits_for_others(section)) // SHIELD
} // SHIELD

pub(super) fn holds_back(entry: &InFlight) -> bool { // SHIELD
    if GATE_ENGAGEMENTS.load(Ordering::Relaxed) == 0 {
        return false;
    }
    let Some(cell) = entry.scope.as_deref() else { // SHIELD
        return false;
    };
    let gates = cell_gates().lock().unwrap();
    let Some(gate) = gates.get(cell) else { // SHIELD
        return false;
    };
    gate.gate.transaction().is_some_and(|section| { // SHIELD
        let driver = gate.holders.get(&section).and_then(|holder| holder.owner); // SHIELD
        driver.is_none() || driver != entry.context.continuation_id() // SHIELD
    }) // SHIELD
} // SHIELD

pub(super) fn holds_back_hangup(entry: &InFlight) -> bool { // SHIELD
    entry.scope.as_deref().is_some_and(transaction_open) // SHIELD
} // SHIELD

pub(super) fn transaction_open(cell: &str) -> bool { // SHIELD
    if GATE_ENGAGEMENTS.load(Ordering::Relaxed) == 0 {
        return false;
    }
    let gates = cell_gates().lock().unwrap();
    gates
        .get(cell)
        .is_some_and(|gate| gate.gate.transaction().is_some()) // SHIELD
} // SHIELD

impl IoContext {
    fn object_was_reset(&self, failure: String) { // SHIELD
        self.reset.lock().unwrap().get_or_insert(failure); // SHIELD
    } // SHIELD

    pub(super) fn take_reset(&self) -> Option<String> { // SHIELD
        self.reset.lock().unwrap().take() // SHIELD
    } // SHIELD

    pub(super) fn cell(&self) -> Option<String> { // SHIELD
        let frames = self.egress.lock().unwrap(); // SHIELD
        frames.last().map(|frame| frame.storage.clone()) // SHIELD
    } // SHIELD
} // SHIELD
