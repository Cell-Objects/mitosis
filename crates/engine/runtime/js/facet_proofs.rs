// Lines that end in "SHIELD" are new or changed by Reactive Technologies LLC,
// Copyright 2026. What is new in them is under the PolyForm Shield License 1.0.0
// only: see LICENSE at the top of the repository. The other lines stay under the
// licenses that NOTICE and THIRD-PARTY-NOTICES.txt name.

use std::collections::BTreeMap;
use std::future::Future;
use std::sync::LazyLock; // SHIELD

use tokio::sync::oneshot;

use super::*;

type Places = BTreeMap<String, Place>; // SHIELD

type Saves = Vec<(String, u64)>; // SHIELD

type Proof = std::result::Result<(), String>; // SHIELD

static PLACES: LazyLock<Mutex<Places>> = LazyLock::new(Mutex::default); // SHIELD

fn places() -> std::sync::MutexGuard<'static, Places> { // SHIELD
    PLACES.lock().expect("facet proofs lock poisoned") // SHIELD
} // SHIELD

struct Place { // SHIELD
    epoch: u64, // SHIELD
    saved: u64, // SHIELD
    proven: u64, // SHIELD
    left: Option<Left>, // SHIELD
    under_way: Option<UnderWay>, // SHIELD
    next: Option<Vec<oneshot::Sender<Proof>>>, // SHIELD
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Left { // SHIELD
    ForAWhile, // SHIELD
    Released, // SHIELD
} // SHIELD

struct UnderWay { // SHIELD
    covers: Saves, // SHIELD
    waiting: Vec<oneshot::Sender<Proof>>, // SHIELD
} // SHIELD

impl Place { // SHIELD
    fn is_proven(&self) -> bool { // SHIELD
        self.proven >= self.saved && self.under_way.is_none() && self.next.is_none() // SHIELD
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Upto { // SHIELD
    Itself, // SHIELD
    Above, // SHIELD
} // SHIELD

fn chain<'a>(room: &'a str, place: &'a str) -> impl Iterator<Item = &'a str> { // SHIELD
    std::iter::successors(Some(place), |it| Some(it.rsplit_once("/facets/")?.0)) // SHIELD
        .take_while(move |it| *it != room) // SHIELD
} // SHIELD

fn saves(places: &Places, room: &str, place: &str, upto: Upto) -> Saves { // SHIELD
    let chain = chain(room, place).take(if upto == Upto::Itself { 1 } else { usize::MAX }); // SHIELD
    chain.filter_map(|it| Some((it.to_string(), places.get(it)?.saved))).collect() // SHIELD
} // SHIELD

fn are_proven(places: &Places, saves: &Saves) -> bool { // SHIELD
    saves.iter().all(|(place, saved)| places.get(place).is_none_or(|it| it.proven >= *saved)) // SHIELD
} // SHIELD

pub(crate) fn opened(place: &str, epoch: u64, restored: bool) -> u64 { // SHIELD
    let mut places = places(); // SHIELD
    if let Some(known) = places.get_mut(place).filter(|known| known.epoch == epoch) { // SHIELD
        known.left = None; // SHIELD
        return known.saved; // SHIELD
    } // SHIELD
    let saved = u64::from(!restored); // SHIELD
    let new = Place { epoch, saved, proven: 0, left: None, under_way: None, next: None }; // SHIELD
    places.insert(place.to_string(), new); // SHIELD
    saved // SHIELD
} // SHIELD

pub(crate) fn saved(place: &str, epoch: u64, position: u64) { // SHIELD
    if let Some(it) = places().get_mut(place).filter(|it| it.epoch == epoch) { // SHIELD
        it.saved = it.saved.max(position); // SHIELD
    } // SHIELD
} // SHIELD

pub(super) fn forget(place: &str, numbers: &HashSet<&str>) { // SHIELD
    let mut places = places(); // SHIELD
    for it in names_below(&places, place, Some(numbers)) { // SHIELD
        places.remove(&it); // SHIELD
    } // SHIELD
} // SHIELD

pub(super) fn leave(room: &str, how: Left) { // SHIELD
    let mut places = places(); // SHIELD
    let left = names_below(&places, room, None); // SHIELD
    for it in &left { // SHIELD
        places.get_mut(it).expect("it is there").left = Some(how); // SHIELD
    } // SHIELD
    drop_the_left(&mut places, left); // SHIELD
} // SHIELD

fn names_below(places: &Places, place: &str, numbers: Option<&HashSet<&str>>) -> Vec<String> { // SHIELD
    facet_runs::below(places, place, numbers).map(|(it, _)| it.clone()).collect() // SHIELD
} // SHIELD

fn drop_the_left(places: &mut Places, these: impl IntoIterator<Item = String>) { // SHIELD
    for it in these { // SHIELD
        let is_over = |it: &Place| match it.left { // SHIELD
            None => false,
            Some(Left::ForAWhile) => it.is_proven(), // SHIELD
            Some(Left::Released) => it.under_way.is_none(), // SHIELD
        }; // SHIELD
        if places.get(&it).is_some_and(is_over) { // SHIELD
            places.remove(&it); // SHIELD
        } // SHIELD
    } // SHIELD
} // SHIELD

pub(super) fn prove( // SHIELD
    room: &str, // SHIELD
    epoch: u64, // SHIELD
    place: &str, // SHIELD
    upto: Upto, // SHIELD
) -> impl Future<Output = std::result::Result<(), GateRefusal>> + Send + 'static { // SHIELD
    let proof = ask(room, epoch, place, upto); // SHIELD
    async move { // SHIELD
        match proof { // SHIELD
            None => Ok(()),
            Some(proof) => proof.await.map_err(|_| GateRefusal::Dropped)?.map_err(GateRefusal::Unpersisted), // SHIELD
        } // SHIELD
    } // SHIELD
} // SHIELD

pub(crate) fn begin(room: &str, epoch: u64, place: &str) { // SHIELD
    drop(ask(room, epoch, place, Upto::Itself)); // SHIELD
} // SHIELD

fn ask(room: &str, epoch: u64, place: &str, upto: Upto) -> Option<oneshot::Receiver<Proof>> { // SHIELD
    let (tell, proof) = oneshot::channel(); // SHIELD
    let mut places = places(); // SHIELD
    let needs = saves(&places, room, place, upto); // SHIELD
    let proven = are_proven(&places, &needs); // SHIELD
    let Some(it) = places.get_mut(place).filter(|it| it.epoch == epoch) else { // SHIELD
        let request = request(room, epoch, place); // SHIELD
        asyncrt::op_handle().spawn(async move { drop(tell.send(request.await)) }); // SHIELD
        return Some(proof); // SHIELD
    }; // SHIELD
    if proven { // SHIELD
        return None; // SHIELD
    } // SHIELD
    let covered = |by: &Saves| needs.iter().all(|(place, saved)| by.iter().any(|(it, upto)| it == place && upto >= saved)); // SHIELD
    match &mut it.under_way { // SHIELD
        Some(under_way) if covered(&under_way.covers) => under_way.waiting.push(tell), // SHIELD
        under_way => { // SHIELD
            it.next.get_or_insert_default().push(tell); // SHIELD
            if under_way.is_none() { // SHIELD
                send_next(&mut places, room, place); // SHIELD
            } // SHIELD
        } // SHIELD
    } // SHIELD
    Some(proof) // SHIELD
} // SHIELD

fn send_next(places: &mut Places, room: &str, place: &str) { // SHIELD
    let covers = saves(places, room, place, Upto::Above); // SHIELD
    let proven = are_proven(places, &covers); // SHIELD
    let Some(it) = places.get_mut(place) else { return }; // SHIELD
    let Some(waiting) = it.next.take() else { return }; // SHIELD
    if proven { // SHIELD
        return answer(waiting, &Ok(())); // SHIELD
    } // SHIELD
    it.under_way = Some(UnderWay { covers, waiting }); // SHIELD
    let epoch = it.epoch; // SHIELD
    let request = request(room, epoch, place); // SHIELD
    let (room, place) = (room.to_string(), place.to_string()); // SHIELD
    asyncrt::op_handle().spawn(async move {
        let proof = request.await; // SHIELD
        let mut places = self::places(); // SHIELD
        let it = places.get_mut(&place).filter(|it| it.epoch == epoch); // SHIELD
        let Some(done) = it.and_then(|it| it.under_way.take()) else { // SHIELD
            return; // SHIELD
        }; // SHIELD
        match &proof { // SHIELD
            Ok(()) => { // SHIELD
                for (place, saved) in &done.covers { // SHIELD
                    if let Some(it) = places.get_mut(place).filter(|it| it.epoch == epoch) { // SHIELD
                        it.proven = it.proven.max(*saved); // SHIELD
                    } // SHIELD
                }
            }
            Err(error) => tracing::debug!(facet = %place, %error, "a facet's saves were not proven"), // SHIELD
        } // SHIELD
        answer(done.waiting, &proof); // SHIELD
        send_next(&mut places, &room, &place); // SHIELD
        drop_the_left(&mut places, done.covers.into_iter().map(|(it, _)| it)); // SHIELD
    }); // SHIELD
} // SHIELD

fn answer(waiting: Vec<oneshot::Sender<Proof>>, proof: &Proof) { // SHIELD
    for tell in waiting { // SHIELD
        drop(tell.send(proof.clone())); // SHIELD
    } // SHIELD
} // SHIELD

fn request(room: &str, epoch: u64, place: &str) -> impl Future<Output = Proof> + Send + 'static { // SHIELD
    let (room, place) = (room.to_string(), place.to_string()); // SHIELD
    async move { // SHIELD
        let proof = ask_facets(|reply| FacetReq::Prove { room, epoch, place, reply }); // SHIELD
        proof.await.map_err(|error| format!("{error:#}")) // SHIELD
    } // SHIELD
} // SHIELD
