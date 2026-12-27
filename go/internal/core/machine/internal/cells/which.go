package cells

import (
	"iter"
	"math"
	"slices"
	"strings"

	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/arith"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/ordered"
)

func (t *Table) InMemory() uint { return t.lists.places }

func (t *Table) Ours() uint { return t.lists.held }

func (t *Table) Sockets() uint { return t.lists.sockets }

func (t *Table) HeldByOutbound() uint { return t.lists.outbound }

func (t *Table) ColdStarts() uint { return uint(t.lists.startPlaces.Len()) }

func (t *Table) Evicting() uint { return uint(t.lists.evicting.Len()) }

func (t *Table) Moving() uint {
	l := &t.lists
	return uint(l.quiescing.Len() + l.swapping.Len() + l.evicting.Len() + l.releasing.Len() + l.adopting.Len())
}

func (t *Table) Quiescing() []core.CellId { return t.lists.quiescing.Keys() }

func (t *Table) Swapping() []core.CellId { return t.lists.swapping.Keys() }

func (t *Table) Renewing() uint { return t.lists.renewing }

func (t *Table) Releasing() []core.CellId { return t.lists.releasing.Keys() }

func (t *Table) Adopting() []core.CellId { return t.lists.adopting.Keys() }

func (t *Table) Resuming() []core.CellId { return t.lists.resuming.Keys() }

func (t *Table) Confirming() []core.CellId { return t.lists.confirming.Keys() }

func (t *Table) QueuedForStart() []core.CellId { return byKey(&t.lists.activationQueue) }

func (t *Table) QueuedForPlace() []core.CellId { return byKey(&t.lists.capacityQueue) }

func (t *Table) NextToStart() (id core.CellId, start Start, some bool) {
	id, _ = first(&t.lists.activationQueue)
	room, _ := t.Room(id)
	waiting, some := room.Phase.(WaitingActivation)
	return id, waiting.Start, some
}

func (t *Table) NextForPlace() (id core.CellId, next Next, some bool) {
	id, _ = first(&t.lists.capacityQueue)
	room, _ := t.Room(id)
	waiting, some := room.Phase.(WaitingCapacity)
	return id, waiting.Next, some
}

func (t *Table) WaitForPlace() uint { return uint(t.lists.capacityQueue.Len()) }

func first[K uint64 | string](list *ordered.OrderedMap[K, core.CellId]) (core.CellId, bool) {
	_, id, ok := list.First()
	return id, ok
}

func byKey[K uint64 | string](list *ordered.OrderedMap[K, core.CellId]) (ids []core.CellId) {
	for _, id := range list.Range() {
		ids = append(ids, id)
	}
	return ids
}

func (t *Table) NextToRenew(want func(version uint64) uint64) (next core.CellId, some bool) {
	for version, rooms := range t.lists.versions.Range() {
		if wanted := want(version); wanted == 0 || wanted == version {
			continue
		}
		if id, _ := rooms.First(); !some || id < next {
			next, some = id, true
		}
	}
	return next, some
}

func (t *Table) NextToClose(closes func(version uint64) (all bool, classes []string)) (next core.CellId, some bool) {
	next, some = t.lists.stopComes.First()
	for rooms := range t.oldRooms(closes) {
		for id := range rooms {
			if !some || id < next {
				next, some = id, true
			}
			break
		}
	}
	return next, some
}

func (t *Table) Overdue(over func(version uint64) (all bool, classes []string)) (ids []core.CellId) {
	for rooms := range t.oldRooms(over) {
		ids = slices.AppendSeq(ids, rooms)
	}
	slices.Sort(ids)
	return slices.Compact(ids)
}

func (t *Table) oldRooms(which func(version uint64) (all bool, classes []string)) iter.Seq[iter.Seq[core.CellId]] {
	return func(yield func(iter.Seq[core.CellId]) bool) {
		for _, list := range []*byVersion{&t.lists.versions, &t.lists.passedOver} {
			for version, rooms := range list.Range() {
				all, classes := which(version)
				if all {
					classes = nil
					if !yield(rooms.Range()) {
						return
					}
				}
				for _, class := range classes {
					if !yield(ofClass(rooms, class)) {
						return
					}
				}
			}
		}
	}
}

func ofClass(rooms *ordered.OrderedSet[core.CellId], class string) iter.Seq[core.CellId] {
	return func(yield func(core.CellId) bool) {
		if rooms.Has(class) && !yield(class) {
			return
		}
		for id := range rooms.RangeFrom(class + ":") {
			if !strings.HasPrefix(id, class+":") || !yield(id) {
				return
			}
		}
	}
}

func (t *Table) NextToDrain() (core.CellId, bool) { return first(&t.lists.drainOrder) }

func (t *Table) NextToRelease() (core.CellId, bool) { return t.lists.releasable.First() }

func (t *Table) NextBrokerToRelease() (core.CellId, bool) {
	for id := range t.lists.releasable.RangeFrom(queueBrokers) {
		return id, strings.HasPrefix(id, queueBrokers)
	}
	return "", false
}

func (t *Table) ToMove(limit uint, stay func(core.CellId, Room) bool) (ids []core.CellId) {
	for _, id := range t.lists.moveOrder.Range() {
		if uint(len(ids)) >= limit {
			break
		}
		if room, _ := t.Room(id); !stay(id, room) {
			ids = append(ids, id)
		}
	}
	return ids
}

func (t *Table) NextToLend(last option.Opt[core.CellId], busy func(core.CellId) bool) (core.CellId, bool) {
	if after, some := last.Get(); some {
		for id, room := range t.rooms.RangeFrom(after + "\x00") {
			if room.mayLend() && !busy(id) {
				return id, true
			}
		}
	}
	for id, room := range t.rooms.Range() {
		if room.mayLend() && !busy(id) {
			return id, true
		}
	}
	return "", false
}

func (r Room) mayLend() bool {
	switch r.Phase.(type) {
	case Resident, EnsuringDurability:
		return !r.keptHere()
	case Inactive, WaitingActivation, ReadingOwner, ReadingNodeLease, RecoveringOwnerLog, WaitingOwnerLogRecovery,
		ReadingCapacity, WaitingCapacity, Acquiring, ReconcilingAcquire, Restoring, Starting, Publishing, Quiescing,
		Swapping, Cleaning, Dormant, HandingOff, Adopting, Remote, Fenced:
		return false
	}
	panic("cells: unknown Phase")
}

func (t *Table) ToShed(busy func(core.CellId) bool) (core.CellId, bool) {
	var best core.CellId
	bestRooms, bestKey, found := uint(math.MaxUint), "", false
	for _, h := range t.lists.heaps.Range() {
		if found && h.rooms > bestRooms {
			continue
		}
		key, id, some := firstIdle(h.mayLeave.Range(), busy)
		if some && (!found || h.rooms < bestRooms || key < bestKey) {
			best, bestRooms, bestKey, found = id, h.rooms, key, true
		}
	}
	if found {
		return best, true
	}
	_, best, found = firstIdle(t.lists.noHeap.Range(), busy)
	return best, found
}

func (t *Table) ToShedLast(busy func(core.CellId) bool) (core.CellId, bool) {
	_, id, some := firstIdle(t.lists.shedLast.Range(), busy)
	return id, some
}

func (t *Table) ToEvictIdle(busy func(core.CellId) bool, nowMonoMs, idleMs uint64) (core.CellId, bool) {
	longAgo := func(then uint64) bool { return arith.SatSubU64(nowMonoMs, then) >= idleMs }
	pick := func(heap *ordered.OrderedMap[string, core.CellId]) (string, core.CellId, bool) {
		for key, id := range heap.Range() {
			room, _ := t.Room(id)
			if room.Use.RefusedMonoMs.IsSome() || !longAgo(room.Use.LastMonoMs) {
				break
			}
			if !busy(id) {
				return key, id, true
			}
		}
		for key, id := range heap.RangeFrom(sortKey("", 1)) {
			room, _ := t.Room(id)
			if refused, _ := room.Use.RefusedMonoMs.Get(); !longAgo(refused) || refused == nowMonoMs {
				break
			}
			if !busy(id) && longAgo(room.Use.LastMonoMs) {
				return key, id, true
			}
		}
		return "", "", false
	}
	bestKey, best, found := pick(&t.lists.noHeap)
	for _, h := range t.lists.heaps.Range() {
		if key, id, some := pick(&h.mayLeave); some && (!found || key < bestKey) {
			bestKey, best, found = key, id, true
		}
	}
	return best, found
}

func firstIdle(heap iter.Seq2[string, core.CellId], stay func(core.CellId) bool) (string, core.CellId, bool) {
	for key, id := range heap {
		if !stay(id) {
			return key, id, true
		}
	}
	return "", "", false
}

func (t *Table) CanEmptyAHeap(busy iter.Seq[core.CellId]) bool {
	if t.lists.heaps.Len() <= 1 {
		return false
	}
	var kept []core.HeapId
	for id := range busy {
		room, _ := t.Room(id)
		if run, ok := runOf(room.Phase); ok && run.Heap.IsSome() {
			kept = append(kept, run.Heap.Value)
		}
	}
	slices.Sort(kept)
	for id, h := range t.lists.heaps.Range() {
		if _, busy := slices.BinarySearch(kept, id); !busy && uint(h.mayLeave.Len()) == h.rooms {
			return true
		}
	}
	return false
}
