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

type differ struct{ words []string }

func (d *differ) text(name string, mine, again any) {
	if mine != again {
		d.words = append(d.words, fmt.Sprintf("%s is %+v, should be %+v", name, mine, again))
	}
}

func list[T comparable](d *differ, name string, mine, again []T) {
	if !slices.Equal(mine, again) {
		d.words = append(d.words, fmt.Sprintf("%s are %+v, should be %+v", name, mine, again))
	}
}

func (r Room) flaws() (flaws []string) {
	_, runs := running(r.Phase)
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
	startPlaces, evicting, releasable, stopComes                   []core.CellId
	activationQueue, capacityQueue                                 []queued
	timedOut                                                       []core.OpId
	ops                                                            map[core.OpId]core.CellId
	drain, move                                                    []used
	versions, passedOver                                           map[uint64][]core.CellId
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
	made := remade{
		ops: map[core.OpId]core.CellId{}, heaps: map[core.HeapId]*remadeHeap{},
		versions: map[uint64][]core.CellId{}, passedOver: map[uint64][]core.CellId{},
	}
	for id, room := range t.rooms.Range() {
		made.add(id, *room)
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

func (m *remade) add(id core.CellId, room Room) {
	usedRoom := used{id: id, use: room.Use}
	put := func(list *[]core.CellId, yes bool) {
		if yes {
			*list = append(*list, id)
		}
	}
	put(&m.releasing, room.ReleaseOp().IsSome())
	put(&m.resuming, resumes(room.Phase))
	put(&m.confirming, confirms(room.Phase))
	put(&m.startPlaces, takesStartPlace(room.Phase))
	_, evicting := eviction(room.Phase)
	put(&m.evicting, evicting)
	for _, op := range room.Ops() {
		m.ops[op] = id
	}

	switch p := room.Phase.(type) {
	case WaitingActivation:
		m.activationQueue = append(m.activationQueue, queued{seq: p.Seq, id: id})
	case WaitingCapacity:
		m.capacityQueue = append(m.capacityQueue, queued{seq: p.Seq, id: id})
	case Starting:
		if p.TimedOut {
			m.timedOut = append(m.timedOut, p.Op)
		}
	case Resident:
		m.drain = append(m.drain, usedRoom)
		put(&m.stopComes, room.Release.IsNone() && p.Run.StopComes)
		switch {
		case room.Release.IsSome() || p.Run.StopComes:
		case room.PassedOver:
			m.passedOver[p.Run.Version] = append(m.passedOver[p.Run.Version], id)
		default:
			m.versions[p.Run.Version] = append(m.versions[p.Run.Version], id)
		}
	case Quiescing:
		put(&m.quiescing, true)
	case Swapping:
		put(&m.swapping, true)
	case Adopting:
		put(&m.adopting, true)
	case Dormant:
		if room.Release.IsNone() && !p.OwesRestore {
			put(&m.releasable, true)
			m.move = append(m.move, usedRoom)
		}
	}

	var live, outbound uint
	for _, kind := range room.LiveSockets().All() {
		live++
		outbound += one(kind == OutboundSocket)
	}
	armed, isArmed := room.Alarm.(Armed)
	_, fires := room.Alarm.(Firing)
	alarmLeft := !fires && (!isArmed || armed.Covered)
	_, resident := room.Phase.(Resident)
	if resident && live > 0 && live == outbound && alarmLeft {
		m.shedLast = append(m.shedLast, usedRoom)
	}
	_, stays := stays(room.Phase)
	m.addHeap(room, stays && live == 0 && alarmLeft, usedRoom)
	m.sockets += live + uint(room.Asleep.Len())
	m.outbound += one(outbound > 0)
	m.renewing += one(renews(room.Phase))
	m.held += one(heldEpoch(room.Phase).IsSome())
	m.places += one(takesPlace(room.Phase))
}

func (m *remade) addHeap(room Room, mayLeave bool, usedRoom used) {
	run, _ := room.OnEngine()
	at, placed := run.Heap.Get()
	if !placed {
		if mayLeave {
			m.noHeap = append(m.noHeap, usedRoom)
		}
		return
	}
	if m.heaps[at] == nil {
		m.heaps[at] = &remadeHeap{}
	}
	m.heaps[at].rooms++
	if mayLeave {
		m.heaps[at].mayLeave = append(m.heaps[at].mayLeave, usedRoom)
	}
}

func one(yes bool) uint {
	if yes {
		return 1
	}
	return 0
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
	list(d, "stopComes", l.stopComes.Keys(), m.stopComes)
	list(d, "activationQueue", inQueue(&l.activationQueue), m.activationQueue)
	list(d, "capacityQueue", inQueue(&l.capacityQueue), m.capacityQueue)
	list(d, "timedOutStarts", l.timedOutStarts.Keys(), m.timedOut)
	list(d, "ops", l.ops.Keys(), slices.Sorted(maps.Keys(m.ops)))
	for op, id := range l.ops.Range() {
		d.text(fmt.Sprintf("the room of operation %d", op), id, m.ops[op])
	}
	list(d, "drainOrder", byKey(&l.drainOrder), ids(m.drain))
	list(d, "moveOrder", byKey(&l.moveOrder), ids(m.move))
	sameVersions(d, "", &l.versions, m.versions)
	sameVersions(d, "passed over ", &l.passedOver, m.passedOver)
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

func sameVersions(d *differ, which string, kept *byVersion, again map[uint64][]core.CellId) {
	list(d, "versions "+which, kept.Keys(), slices.Sorted(maps.Keys(again)))
	for version, rooms := range kept.Range() {
		list(d, fmt.Sprintf("rooms %sof version %d", which, version), rooms.Keys(), again[version])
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
