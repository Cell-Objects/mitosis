package cells

import (
	"cmp"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/ordered"
)

func (t *Table) CheckDerived() (wrong []string) {
	d := differ{}
	made := remake(t)
	made.compare(&d, t)
	for id, room := range t.rooms.Range() {
		for _, flaw := range room.flaws() {
			d.words = append(d.words, fmt.Sprintf("room %s: %s", id, flaw))
		}
	}
	return d.words
}

func (r Room) flaws() (flaws []string) {
	runs := answersToday(View(r.Phase))
	_, firing := r.Alarm.(Firing)
	_, leaving := r.Phase.(EnsuringDurability)
	if firing && (!runs || leaving) {
		flaws = append(flaws, "its alarm runs, and it does not")
	}
	if _, moving := r.Phase.(HandingOff); moving && r.Release.IsSome() {
		flaws = append(flaws, "it is released twice at the same time")
	}
	_, noAlarm := r.Alarm.(NoAlarm)
	if _, fenced := r.Phase.(Fenced); fenced && (!noAlarm || r.Called || r.Asleep.Len() > 0) {
		flaws = append(flaws, "it is fenced and still has something")
	}
	if now, ok := running(r.Phase); ok {
		for socket := range now.Live.All() {
			if r.Asleep.Has(socket) {
				flaws = append(flaws, fmt.Sprintf("WebSocket %d is awake and asleep", socket))
			}
		}
	}
	return flaws
}

type remade struct {
	quiescing, swapping, releasing, adopting, resuming, confirming []core.CellId
	startPlaces, evicting, releasable                              []core.CellId
	activationQueue, capacityQueue                                 []queued
	timedOut                                                       []core.OpId
	ops                                                            map[core.OpId]core.CellId
	drain, move                                                    []used
	versions                                                       map[uint64][]core.CellId
	heaps                                                          map[core.HeapId]*remadeHeap
	noHeap, shedLast                                               []used
	places, held, sockets, outbound, renewing                      uint
}

type queued struct {
	seq uint64
	id  core.CellId
}

type used struct {
	id  core.CellId
	use Use
}

type remadeHeap struct {
	rooms    uint
	mayLeave []used
}

func remake(t *Table) remade {
	made := remade{ops: map[core.OpId]core.CellId{}, versions: map[uint64][]core.CellId{}, heaps: map[core.HeapId]*remadeHeap{}}
	for id, room := range t.rooms.Range() {
		made.add(t.shownAs(id, *room), *room)
	}
	slices.SortFunc(made.activationQueue, bySeq)
	slices.SortFunc(made.capacityQueue, bySeq)
	slices.Sort(made.timedOut)
	slices.SortFunc(made.drain, drainsBefore)
	slices.SortFunc(made.move, func(a, b used) int {
		return cmp.Or(cmp.Compare(a.use.LastMonoMs, b.use.LastMonoMs), cmp.Compare(a.id, b.id))
	})
	slices.SortFunc(made.noHeap, shedsBefore)
	slices.SortFunc(made.shedLast, shedsBefore)
	for _, h := range made.heaps {
		slices.SortFunc(h.mayLeave, shedsBefore)
	}
	return made
}

func bySeq(a, b queued) int { return cmp.Compare(a.seq, b.seq) }

func drainsBefore(a, b used) int {
	broker := func(room used) int {
		if strings.HasPrefix(room.id, queueBrokers) {
			return 1
		}
		return 0
	}
	return cmp.Or(
		cmp.Compare(broker(b), broker(a)), cmp.Compare(b.use.Requests, a.use.Requests),
		cmp.Compare(b.use.LastRequest, a.use.LastRequest), cmp.Compare(b.use.LastMonoMs, a.use.LastMonoMs),
		cmp.Compare(a.id, b.id),
	)
}

func shedsBefore(a, b used) int {
	aAt, aRefused := a.use.RefusedMonoMs.Get()
	bAt, bRefused := b.use.RefusedMonoMs.Get()
	switch {
	case aRefused && !bRefused:
		return 1
	case bRefused && !aRefused:
		return -1
	}
	return cmp.Or(cmp.Compare(aAt, bAt), cmp.Compare(a.use.LastMonoMs, b.use.LastMonoMs), cmp.Compare(a.id, b.id))
}

func (m *remade) add(facts core.CellFacts, room Room) {
	id, usedRoom := facts.Id, used{id: facts.Id, use: room.Use}
	_, resident := facts.Phase.(core.PhaseResident)
	_, dormant := facts.Phase.(core.PhaseDormant)
	put := func(list *[]core.CellId, yes bool) {
		if yes {
			*list = append(*list, id)
		}
	}
	_, adopting := facts.Phase.(core.PhaseAdopting)
	put(&m.quiescing, resident && facts.Quiescing && !facts.Swapping)
	put(&m.swapping, resident && facts.Swapping)
	put(&m.releasing, facts.Releasing.IsSome())
	put(&m.adopting, adopting)
	put(&m.resuming, facts.ResumeDemand)
	put(&m.confirming, facts.Confirming)
	put(&m.startPlaces, startPlaceToday(facts.Phase, facts.Swapping, room))
	put(&m.evicting, evictsToday(facts.Phase))
	released := facts.Releasing.IsNone()
	put(&m.releasable, dormant && released && !facts.RestoreOwed)
	if dormant && released && !facts.RestoreOwed {
		m.move = append(m.move, usedRoom)
	}
	if waiting, ok := room.Phase.(WaitingActivation); ok {
		m.activationQueue = append(m.activationQueue, queued{seq: waiting.Seq, id: id})
	}
	if waiting, ok := room.Phase.(WaitingCapacity); ok {
		m.capacityQueue = append(m.capacityQueue, queued{seq: waiting.Seq, id: id})
	}
	if starting, ok := room.Phase.(Starting); ok && starting.TimedOut {
		m.timedOut = append(m.timedOut, starting.Op)
	}
	for _, op := range opsToday(facts) {
		m.ops[op] = id
	}
	if resident && !facts.Quiescing {
		m.drain = append(m.drain, usedRoom)
		if released {
			m.versions[facts.Generation] = append(m.versions[facts.Generation], id)
		}
	}
	m.addHeap(facts, resident, usedRoom)

	outbound, live, own := false, 0, 0
	for _, socket := range facts.Websockets {
		outbound = outbound || socket.Kind == core.WebSocketKindOutbound
		live += int(one(socket.Kind != core.WebSocketKindHibernatable))
		own += int(one(socket.Kind == core.WebSocketKindOutbound))
	}
	armed, isArmed := facts.Armed.Get()
	if resident && !facts.Quiescing && !facts.Swapping && live > 0 && live == own && facts.Firing.IsNone() && (!isArmed || armed.Covered) {
		m.shedLast = append(m.shedLast, usedRoom)
	}
	m.sockets += uint(len(facts.Websockets))
	m.outbound += one(outbound)
	m.renewing += one(facts.Swapping)
	m.held += one(facts.HeldEpoch.IsSome())
	m.places += one(placeToday(facts.Phase))
}

func (m *remade) addHeap(facts core.CellFacts, resident bool, room used) {
	live := slices.ContainsFunc(facts.Websockets, func(socket core.SocketFacts) bool {
		return socket.Kind != core.WebSocketKindHibernatable
	})
	armed, isArmed := facts.Armed.Get()
	mayLeave := resident && !live && facts.Firing.IsNone() && (!isArmed || armed.Covered)
	at, placed := facts.Isolate.Get()
	if !placed {
		if mayLeave {
			m.noHeap = append(m.noHeap, room)
		}
		return
	}
	if m.heaps[at] == nil {
		m.heaps[at] = &remadeHeap{}
	}
	m.heaps[at].rooms++
	if mayLeave {
		m.heaps[at].mayLeave = append(m.heaps[at].mayLeave, room)
	}
}

func one(yes bool) uint {
	if yes {
		return 1
	}
	return 0
}

func startPlaceToday(phase core.Phase, swapping bool, room Room) bool {
	switch p := phase.(type) {
	case core.PhaseWaitingActivation, core.PhaseWaitingOwnerLogRecovery:
		return false
	case core.PhaseStarting, core.PhasePublishing:
		return !swapping
	case core.PhaseRestoring:
		return true
	case core.PhaseCleaning:
		cleaning, _ := room.Phase.(Cleaning)
		cleanUp, _ := cleaning.Stop.(CleanUp)
		return p.Cause == core.StopCause(core.StopCauseCleanup{}) && cleanUp.Cold
	case core.PhaseReadingOwner, core.PhaseReadingNodeLease, core.PhaseRecoveringOwnerLog, core.PhaseReadingCapacity,
		core.PhaseWaitingCapacity, core.PhaseAcquiring, core.PhaseReconcilingAcquire:
		return true
	case core.PhaseInactive, core.PhaseEnsuringDurability, core.PhaseDormant, core.PhaseAdopting, core.PhaseResident,
		core.PhaseRemote, core.PhaseFenced:
		return false
	}
	panic("cells: unknown core.Phase")
}

func placeToday(phase core.Phase) bool {
	if acquiring, ok := phase.(core.PhaseAcquiring); ok {
		return !acquiring.Dormant
	}
	if reconciling, ok := phase.(core.PhaseReconcilingAcquire); ok {
		return !reconciling.Dormant
	}
	_, restoring := phase.(core.PhaseRestoring)
	_, starting := phase.(core.PhaseStarting)
	return restoring || starting || hasProgramToday(phase)
}

func (m *remade) compare(d *differ, t *Table) {
	l := &t.lists
	list(d, "quiescing", l.quiescing.Keys(), m.quiescing)
	list(d, "swapping", l.swapping.Keys(), m.swapping)
	list(d, "releasing", l.releasing.Keys(), m.releasing)
	list(d, "adopting", l.adopting.Keys(), m.adopting)
	list(d, "resuming", l.resuming.Keys(), m.resuming)
	list(d, "confirming", l.confirming.Keys(), m.confirming)
	list(d, "startPlaces", l.startPlaces.Keys(), m.startPlaces)
	list(d, "evicting", l.evicting.Keys(), m.evicting)
	list(d, "releasable", l.releasable.Keys(), m.releasable)
	list(d, "activationQueue", inQueue(&l.activationQueue), m.activationQueue)
	list(d, "capacityQueue", inQueue(&l.capacityQueue), m.capacityQueue)
	list(d, "timedOutStarts", l.timedOutStarts.Keys(), m.timedOut)
	list(d, "ops", l.ops.Keys(), slices.Sorted(maps.Keys(m.ops)))
	for op, id := range l.ops.Range() {
		d.text(fmt.Sprintf("the room of operation %d", op), id, m.ops[op])
	}
	list(d, "drainOrder", byKey(&l.drainOrder), ids(m.drain))
	list(d, "moveOrder", byKey(&l.moveOrder), ids(m.move))
	list(d, "versions", l.versions.Keys(), slices.Sorted(maps.Keys(m.versions)))
	for version, rooms := range l.versions.Range() {
		list(d, fmt.Sprintf("rooms of version %d", version), rooms.Keys(), m.versions[version])
	}
	list(d, "heaps", l.heaps.Keys(), slices.Sorted(maps.Keys(m.heaps)))
	for id, h := range l.heaps.Range() {
		if again := m.heaps[id]; again != nil {
			d.text(fmt.Sprintf("rooms of heap %d", id), h.rooms, again.rooms)
			list(d, fmt.Sprintf("rooms that may leave heap %d", id), byKey(&h.mayLeave), ids(again.mayLeave))
		}
	}
	list(d, "noHeap", byKey(&l.noHeap), ids(m.noHeap))
	list(d, "shedLast", byKey(&l.shedLast), ids(m.shedLast))
	d.text("places", l.places, m.places)
	d.text("held", l.held, m.held)
	d.text("sockets", l.sockets, m.sockets)
	d.text("outbound", l.outbound, m.outbound)
	d.text("renewing", l.renewing, m.renewing)
	for _, seqs := range [][]queued{m.activationQueue, m.capacityQueue} {
		for _, waiting := range seqs {
			if waiting.seq == 0 || waiting.seq > t.arrivals {
				d.words = append(d.words, fmt.Sprintf("room %s has the queue number %d, and the last one given was %d", waiting.id, waiting.seq, t.arrivals))
			}
		}
	}
}

func inQueue(list *ordered.OrderedMap[uint64, core.CellId]) (rooms []queued) {
	for seq, id := range list.Range() {
		rooms = append(rooms, queued{seq: seq, id: id})
	}
	return rooms
}

func ids(rooms []used) (out []core.CellId) {
	for _, room := range rooms {
		out = append(out, room.id)
	}
	return out
}
