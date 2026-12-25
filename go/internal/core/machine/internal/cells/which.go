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

func (t *Table) OldVersions(want func(version uint64) uint64, limit uint) (ids []core.CellId) {
	var old []*ordered.OrderedSet[core.CellId]
	for version, rooms := range t.lists.versions.Range() {
		if wanted := want(version); wanted != 0 && wanted != version {
			old = append(old, rooms)
		}
	}
	from := ""
	for uint(len(ids)) < limit {
		next := option.None[core.CellId]()
		for _, rooms := range old {
			for id := range rooms.RangeFrom(from) {
				if lowest, some := next.Get(); !some || id < lowest {
					next = option.Some(id)
				}
				break
			}
		}
		id, some := next.Get()
		if !some {
			break
		}
		ids = append(ids, id)
		from = id + "\x00"
	}
	return ids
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
	return t.shedWhere(func(heap *ordered.OrderedMap[string, core.CellId]) (string, core.CellId, bool) {
		return firstIdle(heap.Range(), busy)
	})
}

func (t *Table) ToShedLast(busy func(core.CellId) bool) (core.CellId, bool) {
	_, id, some := firstIdle(t.lists.shedLast.Range(), busy)
	return id, some
}

func (t *Table) ToEvictIdle(busy func(core.CellId) bool, nowMonoMs, idleMs uint64) (core.CellId, bool) {
	longAgo := func(then uint64) bool { return arith.SatSubU64(nowMonoMs, then) >= idleMs }
	return t.shedWhere(func(heap *ordered.OrderedMap[string, core.CellId]) (string, core.CellId, bool) {
		for key, id := range heap.Range() {
			room, _ := t.Room(id)
			if room.Use.RefusedMonoMs.IsSome() || !longAgo(room.Use.LastMonoMs) {
				break
			}
			if !busy(id) {
				return key, id, true
			}
		}
		return firstIdle(heap.RangeFrom(sortKey("", 1)), func(id core.CellId) bool {
			room, _ := t.Room(id)
			refused, _ := room.Use.RefusedMonoMs.Get()
			return busy(id) || !longAgo(room.Use.LastMonoMs) || !longAgo(refused)
		})
	})
}

func firstIdle(heap iter.Seq2[string, core.CellId], stay func(core.CellId) bool) (string, core.CellId, bool) {
	for key, id := range heap {
		if !stay(id) {
			return key, id, true
		}
	}
	return "", "", false
}

func (t *Table) shedWhere(pick func(*ordered.OrderedMap[string, core.CellId]) (string, core.CellId, bool)) (core.CellId, bool) {
	var best core.CellId
	bestRooms, bestKey, found := uint(math.MaxUint), "", false
	for _, h := range t.lists.heaps.Range() {
		if found && h.rooms > bestRooms {
			continue
		}
		key, id, some := pick(&h.mayLeave)
		if some && (!found || h.rooms < bestRooms || key < bestKey) {
			best, bestRooms, bestKey, found = id, h.rooms, key, true
		}
	}
	if found {
		return best, true
	}
	_, best, found = pick(&t.lists.noHeap)
	return best, found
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
