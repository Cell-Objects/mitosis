package cells

import (
	"cmp"

	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/ordered"
)

type lists struct {
	quiescing, swapping            ordered.OrderedSet[core.CellId]
	releasing, adopting            ordered.OrderedSet[core.CellId]
	resuming, confirming           ordered.OrderedSet[core.CellId]
	startPlaces, evicting          ordered.OrderedSet[core.CellId]
	releasable                     ordered.OrderedSet[core.CellId]
	activationQueue, capacityQueue ordered.OrderedMap[uint64, core.CellId]
	ops                            ordered.OrderedMap[core.OpId, core.CellId]
	timedOutStarts                 ordered.OrderedMap[core.OpId, core.CellId]
	drainOrder, moveOrder          ordered.OrderedMap[string, core.CellId]
	versions                       ordered.OrderedMap[uint64, *ordered.OrderedSet[core.CellId]]
	heaps                          ordered.OrderedMap[core.HeapId, *heap]
	noHeap                         ordered.OrderedMap[string, core.CellId]
	shedLast                       ordered.OrderedMap[string, core.CellId]

	places   uint
	held     uint
	sockets  uint
	outbound uint
	renewing uint
}

type heap struct {
	rooms    uint
	mayLeave ordered.OrderedMap[string, core.CellId]
}

type keys struct {
	quiescing, swapping, adopting, resuming, confirming bool
	startPlace, evicting, releasable                    bool
	place, held, outbound, renewing                     bool

	activationSeq, capacitySeq option.Opt[uint64]
	phaseOp, releaseOp, runOp  option.Opt[core.OpId]
	timedOut                   option.Opt[core.OpId]
	drain, move, shed, last    option.Opt[string]
	version                    option.Opt[uint64]
	heap                       option.Opt[core.HeapId]
	sockets                    uint
}

func (r Room) keys(id core.CellId) keys {
	_, evicting := eviction(r.Phase)
	k := keys{
		resuming: resumes(r.Phase), confirming: confirms(r.Phase),
		startPlace: takesStartPlace(r.Phase), evicting: evicting, releasable: r.releasable(),
		place: takesPlace(r.Phase), held: heldEpoch(r.Phase).IsSome(), outbound: r.live().Outbound() > 0,
		renewing: renews(r.Phase),
		phaseOp:  phaseOp(r.Phase), releaseOp: r.ReleaseOp(),
		drain: r.drainKey(id), move: r.moveKey(id), shed: r.shedKey(id), last: r.shedLastKey(id),
		sockets: uint(r.sockets()),
	}
	if firing, ok := r.firing(); ok {
		k.runOp = option.Some(firing.Op)
	}
	if run, ok := runOf(r.Phase); ok {
		k.heap = run.Heap
	}
	switch p := r.Phase.(type) {
	case WaitingActivation:
		k.activationSeq = option.Some(p.Seq)
	case WaitingCapacity:
		k.capacitySeq = option.Some(p.Seq)
	case Starting:
		if p.TimedOut {
			k.timedOut = option.Some(p.Op)
		}
	case Resident:
		if r.Release.IsNone() {
			k.version = option.Some(p.Run.Version)
		}
	case Quiescing:
		k.quiescing = true
	case Swapping:
		k.swapping = true
	case Adopting:
		k.adopting = true
	case Inactive, ReadingOwner, ReadingNodeLease, RecoveringOwnerLog, WaitingOwnerLogRecovery, ReadingCapacity,
		Acquiring, ReconcilingAcquire, Restoring, Publishing, EnsuringDurability, Cleaning, Dormant, HandingOff,
		Remote, Fenced:
	}
	return k
}

func (l *lists) change(id core.CellId, was, now keys) {
	if was == now {
		return
	}
	member(&l.quiescing, id, was.quiescing, now.quiescing)
	member(&l.swapping, id, was.swapping, now.swapping)
	member(&l.releasing, id, was.releaseOp.IsSome(), now.releaseOp.IsSome())
	member(&l.adopting, id, was.adopting, now.adopting)
	member(&l.resuming, id, was.resuming, now.resuming)
	member(&l.confirming, id, was.confirming, now.confirming)
	member(&l.startPlaces, id, was.startPlace, now.startPlace)
	member(&l.evicting, id, was.evicting, now.evicting)
	member(&l.releasable, id, was.releasable, now.releasable)

	rekey(&l.activationQueue, id, was.activationSeq, now.activationSeq)
	rekey(&l.capacityQueue, id, was.capacitySeq, now.capacitySeq)
	rekey(&l.ops, id, was.phaseOp, now.phaseOp)
	rekey(&l.ops, id, was.releaseOp, now.releaseOp)
	rekey(&l.ops, id, was.runOp, now.runOp)
	rekey(&l.timedOutStarts, id, was.timedOut, now.timedOut)
	rekey(&l.drainOrder, id, was.drain, now.drain)
	rekey(&l.moveOrder, id, was.move, now.move)
	rekey(&l.shedLast, id, was.last, now.last)

	l.changeVersion(id, was.version, now.version)
	l.changeHeap(id, was, now)

	count(&l.places, was.place, now.place)
	count(&l.held, was.held, now.held)
	count(&l.outbound, was.outbound, now.outbound)
	count(&l.renewing, was.renewing, now.renewing)
	l.sockets = l.sockets - was.sockets + now.sockets
}

func (l *lists) changeVersion(id core.CellId, was, now option.Opt[uint64]) {
	if was == now {
		return
	}
	if version, ok := was.Get(); ok {
		rooms, _ := l.versions.Get(version)
		rooms.Delete(id)
		if rooms.Len() == 0 {
			l.versions.Delete(version)
		}
	}
	if version, ok := now.Get(); ok {
		rooms, known := l.versions.Get(version)
		if !known {
			rooms = &ordered.OrderedSet[core.CellId]{}
			l.versions.Set(version, rooms)
		}
		rooms.Insert(id)
	}
}

func (l *lists) changeHeap(id core.CellId, was, now keys) {
	if was.heap == now.heap && was.shed == now.shed {
		return
	}
	if at, ok := was.heap.Get(); ok {
		h, _ := l.heaps.Get(at)
		rekey(&h.mayLeave, id, was.shed, option.None[string]())
		h.rooms--
		if h.rooms == 0 {
			l.heaps.Delete(at)
		}
	} else {
		rekey(&l.noHeap, id, was.shed, option.None[string]())
	}
	if at, ok := now.heap.Get(); ok {
		h, known := l.heaps.Get(at)
		if !known {
			h = &heap{}
			l.heaps.Set(at, h)
		}
		rekey(&h.mayLeave, id, option.None[string](), now.shed)
		h.rooms++
	} else {
		rekey(&l.noHeap, id, option.None[string](), now.shed)
	}
}

func member(list *ordered.OrderedSet[core.CellId], id core.CellId, was, now bool) {
	switch {
	case now && !was:
		list.Insert(id)
	case was && !now:
		list.Delete(id)
	}
}

func rekey[K cmp.Ordered](list *ordered.OrderedMap[K, core.CellId], id core.CellId, was, now option.Opt[K]) {
	if was == now {
		return
	}
	if key, ok := was.Get(); ok {
		list.Delete(key)
	}
	if key, ok := now.Get(); ok {
		list.Set(key, id)
	}
}

func count(total *uint, was, now bool) {
	switch {
	case now && !was:
		*total++
	case was && !now:
		*total--
	}
}

func (l *lists) clone() lists {
	return lists{
		quiescing: l.quiescing.Clone(), swapping: l.swapping.Clone(),
		releasing: l.releasing.Clone(), adopting: l.adopting.Clone(),
		resuming: l.resuming.Clone(), confirming: l.confirming.Clone(),
		startPlaces: l.startPlaces.Clone(), evicting: l.evicting.Clone(),
		releasable:      l.releasable.Clone(),
		activationQueue: l.activationQueue.Clone(nil), capacityQueue: l.capacityQueue.Clone(nil),
		ops: l.ops.Clone(nil), timedOutStarts: l.timedOutStarts.Clone(nil),
		drainOrder: l.drainOrder.Clone(nil), moveOrder: l.moveOrder.Clone(nil),
		versions: l.versions.Clone(func(rooms *ordered.OrderedSet[core.CellId]) *ordered.OrderedSet[core.CellId] {
			copied := rooms.Clone()
			return &copied
		}),
		heaps: l.heaps.Clone(func(h *heap) *heap {
			return &heap{rooms: h.rooms, mayLeave: h.mayLeave.Clone(nil)}
		}),
		noHeap: l.noHeap.Clone(nil), shedLast: l.shedLast.Clone(nil),
		places: l.places, held: l.held, sockets: l.sockets, outbound: l.outbound, renewing: l.renewing,
	}
}
