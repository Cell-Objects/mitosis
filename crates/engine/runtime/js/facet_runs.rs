// Lines that end in "SHIELD" are new or changed by Reactive Technologies LLC,
// Copyright 2026. What is new in them is under the PolyForm Shield License 1.0.0
// only: see LICENSE at the top of the repository. The other lines stay under the
// licenses that NOTICE and THIRD-PARTY-NOTICES.txt name.

use std::collections::BTreeMap;
use std::future::Future;
use std::sync::LazyLock; // SHIELD

use tokio::sync::watch; // SHIELD
use tokio::sync::Notify;


use super::*;
use crate::storage::StorageIdentity; // SHIELD

type Runs = BTreeMap<String, Vec<Arc<Run>>>; // SHIELD

static RUNS: LazyLock<Mutex<Runs>> = LazyLock::new(Mutex::default); // SHIELD

static LEFT: Notify = Notify::const_new(); // SHIELD

fn runs() -> std::sync::MutexGuard<'static, Runs> { // SHIELD
    RUNS.lock().expect("facet runs lock poisoned") // SHIELD
} // SHIELD

async fn wait_for(ready: impl Fn(&Runs) -> bool) { // SHIELD
    loop { // SHIELD
        let mut left = std::pin::pin!(LEFT.notified()); // SHIELD
        left.as_mut().enable(); // SHIELD
        if ready(&runs()) { // SHIELD
            return; // SHIELD
        } // SHIELD
        left.await; // SHIELD
    } // SHIELD
} // SHIELD

pub(super) fn below<'a, T>( // SHIELD
    table: &'a BTreeMap<String, T>, // SHIELD
    place: &str, // SHIELD
    numbers: Option<&'a HashSet<&str>>, // SHIELD
) -> impl Iterator<Item = (&'a String, &'a T)> { // SHIELD
    let facets = format!("{place}/facets/"); // SHIELD
    table // SHIELD
        .range(facets.clone()..) // SHIELD
        .map_while(move |(place, its)| Some((place.strip_prefix(&facets)?, (place, its)))) // SHIELD
        .filter(move |(rest, _)| { // SHIELD
            let number = rest.split('/').next().unwrap_or_default(); // SHIELD
            numbers.is_none_or(|numbers| numbers.contains(number)) // SHIELD
        }) // SHIELD
        .map(|(_, its)| its) // SHIELD
} // SHIELD

pub struct Run { // SHIELD
    pub(super) scope: String, // SHIELD
    pub(super) place: String, // SHIELD
    pub(super) root: String, // SHIELD
    pub(super) epoch: u64, // SHIELD
    pub(super) heard: Arc<crate::storage::Heard>, // SHIELD
    state: watch::Sender<State>, // SHIELD
} // SHIELD

#[derive(Default)]
struct State {
    open: Option<Open>, // SHIELD
    failed: Option<String>, // SHIELD
    ended: Option<turn_watch::Cut>, // SHIELD
    working: usize, // SHIELD
} // SHIELD

#[derive(Clone)]
pub(super) struct Open { // SHIELD
    pub(super) slot: Arc<crate::pool::Slot>, // SHIELD
    pub(super) opening: u64, // SHIELD
    pub(super) made_with: Arc<MadeWith>, // SHIELD
} // SHIELD

pub(super) struct Working(Arc<Run>); // SHIELD

impl Drop for Working { // SHIELD
    fn drop(&mut self) {
        self.0.state.send_modify(|state| state.working -= 1); // SHIELD
    } // SHIELD
} // SHIELD

pub(super) fn join<F>( // SHIELD
    parent: &StorageIdentity,
    parent_opening: Option<u64>, // SHIELD
    number: &str, // SHIELD
    scope: impl FnOnce(&str) -> String, // SHIELD
    open: impl FnOnce(Arc<Run>) -> F, // SHIELD
) -> Result<Arc<Run>, String> // SHIELD
where // SHIELD
    F: Future<Output = Result<(), String>> + Send + 'static, // SHIELD
{ // SHIELD
    let mut runs = runs(); // SHIELD
    if let Some(opening) = parent_opening { // SHIELD
        let above = runs.get(&parent.place).and_then(|runs| runs.last()); // SHIELD
        if !above.is_some_and(|above| above.is_open(opening)) { // SHIELD
            return Err("the parent Durable Object stopped".to_string()); // SHIELD
        } // SHIELD
    } // SHIELD
    let place = format!("{}/facets/{number}", parent.place); // SHIELD
    let there = runs.entry(place.clone()).or_default(); // SHIELD
    if let Some(run) = there.last().filter(|run| run.ended().is_none()) { // SHIELD
        run.heard.hear(parent.root_saves); // SHIELD
        return Ok(run.clone()); // SHIELD
    } // SHIELD
    let run = Arc::new(Run { // SHIELD
        scope: scope(&place), // SHIELD
        place, // SHIELD
        root: parent.root_scope.clone(),
        epoch: parent.epoch,
        heard: Arc::default(), // SHIELD
        state: watch::Sender::default(), // SHIELD
    }); // SHIELD
    run.heard.hear(parent.root_saves); // SHIELD
    there.push(run.clone()); // SHIELD
    let working = run.work().expect("a new run has not ended"); // SHIELD
    let opening = open(run.clone()); // SHIELD
    asyncrt::spawn(async move {
        let run = working.0.clone(); // SHIELD
        let first = |runs: &Runs| runs[&run.place].first().is_some_and(|it| Arc::ptr_eq(it, &run)); // SHIELD
        let opened = asyncrt::select_biased! { // SHIELD
            "nobody waits for a run that is over"; // SHIELD
            _ = run.until(|state| state.ended.is_some()) => Ok(()), // SHIELD
            opened = async { // SHIELD
                wait_for(first).await; // SHIELD
                opening.await // SHIELD
            } => opened, // SHIELD
        }; // SHIELD
        if let Err(error) = opened { // SHIELD
            run.fail(error); // SHIELD
        } // SHIELD
    }); // SHIELD
    Ok(run) // SHIELD
} // SHIELD

pub(super) fn at_work(place: &str, opening: u64) -> Option<(Arc<Run>, Working)> { // SHIELD
    let runs = runs(); // SHIELD
    let run = runs.get(place)?.iter().find(|run| run.is_open(opening))?; // SHIELD
    Some((run.clone(), run.work()?)) // SHIELD
} // SHIELD

pub(super) fn made_with(place: &str, opening: u64) -> Option<Arc<MadeWith>> { // SHIELD
    let runs = runs(); // SHIELD
    let run = runs.get(place)?.iter().find(|run| run.is_open(opening))?; // SHIELD
    let state = run.state.borrow(); // SHIELD
    Some(state.open.as_ref()?.made_with.clone()) // SHIELD
} // SHIELD

pub(super) fn end_below( // SHIELD
    place: &str, // SHIELD
    numbers: Option<&HashSet<&str>>, // SHIELD
    cut: &turn_watch::Cut, // SHIELD
) -> Vec<Arc<Run>> { // SHIELD
    end_among(&runs(), place, numbers, cut) // SHIELD
} // SHIELD

fn end_among( // SHIELD
    runs: &Runs, // SHIELD
    place: &str, // SHIELD
    numbers: Option<&HashSet<&str>>, // SHIELD
    cut: &turn_watch::Cut, // SHIELD
) -> Vec<Arc<Run>> { // SHIELD
    let mut ended: Vec<_> = below(runs, place, numbers) // SHIELD
        .flat_map(|(_, runs)| runs) // SHIELD
        .filter(|run| run.end(cut)) // SHIELD
        .cloned() // SHIELD
        .collect(); // SHIELD
    ended.sort_by_key(|run| std::cmp::Reverse(run.place.matches("/facets/").count())); // SHIELD
    ended // SHIELD
} // SHIELD

pub(super) fn end_with(instance: &turn_watch::Instance) { // SHIELD
    let Some(cut) = instance.cut() else { // SHIELD
        return; // SHIELD
    }; // SHIELD
    let ended = { // SHIELD
        let runs = runs(); // SHIELD
        if instance.ended() { // SHIELD
            return; // SHIELD
        } // SHIELD
        let facet = runs.iter().find(|(_, its)| its.iter().any(|run| run.scope == instance.scope)); // SHIELD
        let place = facet.map_or(&instance.scope, |(place, _)| place); // SHIELD
        end_among(&runs, place, None, cut) // SHIELD
    }; // SHIELD
    for run in ended { // SHIELD
        if let Some(slot) = run.slot() { // SHIELD
            slot.isolate().end(&run.scope, cut.clone()); // SHIELD
        } // SHIELD
        run.close(cut.clone(), false); // SHIELD
    } // SHIELD
} // SHIELD

pub(super) fn is_open(place: &str, epoch: u64) -> bool { // SHIELD
    let runs = runs(); // SHIELD
    let mut there = runs.get(place).into_iter().flatten(); // SHIELD
    there.any(|run| run.epoch == epoch && run.state.borrow().open.is_some()) // SHIELD
} // SHIELD


pub(super) async fn closed_below(place: &str, numbers: Option<&HashSet<&str>>) { // SHIELD
    wait_for(|runs| below(runs, place, numbers).next().is_none()).await; // SHIELD
} // SHIELD

impl Run { // SHIELD
    pub(super) fn prove( // SHIELD
        &self, // SHIELD
        upto: facet_proofs::Upto, // SHIELD
    ) -> impl Future<Output = std::result::Result<(), GateRefusal>> + Send + 'static { // SHIELD
        facet_proofs::prove(&self.root, self.epoch, &self.place, upto) // SHIELD
    } // SHIELD

    pub(super) async fn prove_answer(&self, upto: facet_proofs::Upto) -> Result<(), String> { // SHIELD
        asyncrt::select_biased! {
            "an answer that is proven counts"; // SHIELD
            proven = self.prove(upto) => proven.map_err(|refusal| format!("facet reply: {refusal}")), // SHIELD
            _ = self.until(|state| state.ended.is_some()) => { // SHIELD
                Err(self.ended().map(|cut| cut.message(None)).unwrap_or_default()) // SHIELD
            } // SHIELD
        } // SHIELD
    } // SHIELD

    pub(super) fn ended(&self) -> Option<turn_watch::Cut> { // SHIELD
        self.state.borrow().ended.clone() // SHIELD
    } // SHIELD

    fn is_open(&self, opening: u64) -> bool { // SHIELD
        let state = self.state.borrow(); // SHIELD
        state.ended.is_none() && state.open.as_ref().is_some_and(|open| open.opening == opening) // SHIELD
    } // SHIELD

    fn work(self: &Arc<Self>) -> Option<Working> { // SHIELD
        let begun = self.state.send_if_modified(|state| { // SHIELD
            let goes_on = state.ended.is_none() && state.failed.is_none(); // SHIELD
            state.working += usize::from(goes_on); // SHIELD
            goes_on // SHIELD
        }); // SHIELD
        begun.then(|| Working(self.clone())) // SHIELD
    } // SHIELD

    async fn until(&self, ready: impl FnMut(&State) -> bool) { // SHIELD
        let mut state = self.state.subscribe(); // SHIELD
        let _ = state.wait_for(ready).await; // SHIELD
    } // SHIELD

    pub(super) async fn opened(self: &Arc<Self>) -> Result<(Working, Open), String> { // SHIELD
        self.until(|state| state.open.is_some() || state.failed.is_some() || state.ended.is_some()) // SHIELD
            .await; // SHIELD
        let open = self.state.borrow().open.clone(); // SHIELD
        if let (Some(open), Some(working)) = (open, self.work()) { // SHIELD
            return Ok((working, open)); // SHIELD
        } // SHIELD
        let state = self.state.borrow(); // SHIELD
        Err(match &state.ended { // SHIELD
            Some(cut) => cut.message(None), // SHIELD
            None => state.failed.clone().unwrap_or_default(), // SHIELD
        }) // SHIELD
    } // SHIELD

    pub(super) fn is_opened(&self, open: Open) { // SHIELD
        self.state.send_modify(|state| state.open = Some(open)); // SHIELD
    } // SHIELD

    fn fail(self: &Arc<Self>, error: String) { // SHIELD
        self.leave(); // SHIELD
        self.state.send_modify(|state| state.failed = Some(error)); // SHIELD
    } // SHIELD

    fn leave(self: &Arc<Self>) { // SHIELD
        let mut runs = runs(); // SHIELD
        if let Some(there) = runs.get_mut(&self.place) { // SHIELD
            there.retain(|run| !Arc::ptr_eq(run, self)); // SHIELD
            if there.is_empty() { // SHIELD
                runs.remove(&self.place); // SHIELD
            } // SHIELD
        } // SHIELD
        drop(runs); // SHIELD
        LEFT.notify_waiters(); // SHIELD
    } // SHIELD

    fn end(&self, cut: &turn_watch::Cut) -> bool { // SHIELD
        self.state.send_if_modified(|state| { // SHIELD
            let first = state.ended.is_none() && state.failed.is_none(); // SHIELD
            if first { // SHIELD
                state.ended = Some(cut.clone()); // SHIELD
            } // SHIELD
            first // SHIELD
        }) // SHIELD
    } // SHIELD

    pub(super) fn slot(&self) -> Option<Arc<crate::pool::Slot>> { // SHIELD
        self.state.borrow().open.as_ref().map(|open| open.slot.clone()) // SHIELD
    }

    pub(super) fn close(self: Arc<Self>, cut: turn_watch::Cut, told: bool) { // SHIELD
        let claimed = self.slot().map(|slot| slot.affiliate()); // SHIELD
        if let Some(slot) = claimed.as_ref().filter(|_| !told) { // SHIELD
            slot.slot().isolate().end_soon(&self.scope, cut.clone()); // SHIELD
        } // SHIELD
        asyncrt::spawn(async move {
            if let Some(slot) = claimed.as_ref().filter(|_| !told) { // SHIELD
                let slot = slot.slot(); // SHIELD
                slot.turn_if_there(|worker| worker.end_facet(&self.scope, &cut)).await; // SHIELD
            } // SHIELD
            self.until(|state| state.working == 0).await; // SHIELD
            closed_below(&self.place, None).await; // SHIELD
            if let Some(slot) = self.slot() { // SHIELD
                let closed = slot.turn_if_there(|worker| worker.close_facet(&self.scope)).await; // SHIELD
                if let Some(Err(error)) = closed { // SHIELD
                    tracing::warn!(facet = %self.place, %error, "a facet was not let go of"); // SHIELD
                } // SHIELD
            } // SHIELD
            let why = match cut { // SHIELD
                turn_watch::Cut::Stop(_) => "the parent Durable Object was released", // SHIELD
                _ => "the Durable Object facet was aborted", // SHIELD
            }; // SHIELD
            ws_close_facet(&self.scope, why); // SHIELD
            self.leave(); // SHIELD
        }); // SHIELD
    } // SHIELD
} // SHIELD
