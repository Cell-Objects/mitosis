package cells

import (
	"cmp"
	"fmt"
	"slices"

	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
)

func (t *Table) Same(today core.Facts) (differences []string) {
	today, _ = clean(today)
	d := differ{}
	d.text("node", t.node, today.Node)
	theirs := map[core.CellId]core.CellFacts{}
	for _, room := range today.Cells {
		theirs[room.Id] = room
		if !t.rooms.Has(room.Id) {
			d.words = append(d.words, fmt.Sprintf("room %s is missing", room.Id))
		}
	}
	for id, room := range t.rooms.Range() {
		facts, known := theirs[id]
		if !known {
			d.words = append(d.words, fmt.Sprintf("today's core knows no room %s", id))
			continue
		}
		d.room(t.shownAs(id, *room), facts)
	}
	d.lists(t.shownLists(), today.Lists)
	return d.words
}

type differ struct {
	where string
	words []string
}

func (d *differ) text(name string, mine, theirs any) {
	if mine != theirs {
		d.words = append(d.words, fmt.Sprintf("%s%s is %+v, should be %+v", d.where, name, mine, theirs))
	}
}

func list[T comparable](d *differ, name string, mine, theirs []T) {
	if !slices.Equal(mine, theirs) {
		d.words = append(d.words, fmt.Sprintf("%s%s are %+v, should be %+v", d.where, name, mine, theirs))
	}
}

func (d *differ) room(mine, theirs core.CellFacts) {
	d.where = fmt.Sprintf("room %s: ", mine.Id)
	d.text("phase", mine.Phase, theirs.Phase)
	d.text("saves", savedUpTo(mine), savedUpTo(theirs))
	d.text("ownerLogRecoveryAttempts", mine.OwnerLogRecoveryAttempts, theirs.OwnerLogRecoveryAttempts)
	d.text("quiescing", mine.Quiescing, theirs.Quiescing)
	list(d, "websockets", mine.Websockets, theirs.Websockets)
	d.text("waitingForClaim", mine.WaitingForClaim, theirs.WaitingForClaim)
	d.text("waitingForRestore", mine.WaitingForRestore, theirs.WaitingForRestore)
	d.text("waitingToReadOwner", mine.WaitingToReadOwner, theirs.WaitingToReadOwner)
	d.text("waitingToRestore", mine.WaitingToRestore, theirs.WaitingToRestore)
	d.text("releasing", mine.Releasing, theirs.Releasing)
	d.text("evictRebalance", mine.EvictRebalance, theirs.EvictRebalance)
	d.text("heldEpoch", mine.HeldEpoch, theirs.HeldEpoch)
	d.text("handoff", mine.Handoff, theirs.Handoff)
	d.text("armed", mine.Armed, theirs.Armed)
	d.text("firing", mine.Firing, theirs.Firing)
	d.text("alarmSource", mine.AlarmSource, theirs.AlarmSource)
	d.text("alarmWake", mine.AlarmWake, theirs.AlarmWake)
	d.text("resumeDemand", mine.ResumeDemand, theirs.ResumeDemand)
	d.text("restoreOwed", mine.RestoreOwed, theirs.RestoreOwed)
	d.text("lostHere", mine.LostHere, theirs.LostHere)
	d.text("confirming", mine.Confirming, theirs.Confirming)
	d.text("evictionRefusedMonoMs", mine.EvictionRefusedMonoMs, theirs.EvictionRefusedMonoMs)
	d.text("isolate", mine.Isolate, theirs.Isolate)
	d.text("generation", mine.Generation, theirs.Generation)
	d.text("swapping", mine.Swapping, theirs.Swapping)
	d.text("swapCancelled", mine.SwapCancelled, theirs.SwapCancelled)
	d.text("queuedGeneration", mine.QueuedGeneration, theirs.QueuedGeneration)
	d.text("lastUsedMonoMs", mine.LastUsedMonoMs, theirs.LastUsedMonoMs)
	d.text("lastUsedRequest", mine.LastUsedRequest, theirs.LastUsedRequest)
	d.text("localRequestCount", mine.LocalRequestCount, theirs.LocalRequestCount)
	d.where = ""
}

func savedUpTo(room core.CellFacts) option.Opt[uint64] {
	saves, some := room.Saves.Get()
	if !some {
		return option.None[uint64]()
	}
	return option.Some(saves.Position)
}

func (d *differ) lists(mine, theirs core.CellListFacts) {
	list(d, "quiescing rooms", mine.Quiescing, theirs.Quiescing)
	list(d, "releasing rooms", mine.Releasing, theirs.Releasing)
	list(d, "adopting rooms", mine.Adopting, theirs.Adopting)
	list(d, "resuming rooms", mine.Resuming, theirs.Resuming)
	list(d, "confirming rooms", mine.Confirming, theirs.Confirming)
	list(d, "rooms queued for a start", mine.ActivationQueue, theirs.ActivationQueue)
	list(d, "rooms queued for a place", mine.CapacityQueue, theirs.CapacityQueue)
	list(d, "places for cold starts", mine.ActivationPermits, theirs.ActivationPermits)
	list(d, "evictions", mine.EvictionPermits, theirs.EvictionPermits)
	list(d, "operations", mine.Ops, theirs.Ops)
	list(d, "starts that timed out", mine.TimedOutStarts, theirs.TimedOutStarts)
	d.text("occupied", mine.Occupied, theirs.Occupied)
	same := func(a, b core.NotifyFacts) bool { return a.Op == b.Op && slices.Equal(a.Requests, b.Requests) }
	if !slices.EqualFunc(mine.EvictionNotify, theirs.EvictionNotify, same) {
		d.words = append(d.words, fmt.Sprintf("who is told of evictions: %+v, should be %+v", mine.EvictionNotify, theirs.EvictionNotify))
	}
}

func (t *Table) shownAs(id core.CellId, room Room) core.CellFacts {
	facts := core.CellFacts{
		Id: id, Phase: View(room.Phase),
		OwnerLogRecoveryAttempts: recoveries(room.Phase), HeldEpoch: heldEpoch(room.Phase), LostHere: lostHere(room.Phase),
		Confirming: confirms(room.Phase), ResumeDemand: resumes(room.Phase),
		Releasing: room.ReleaseOp(), AlarmSource: room.AlarmSource, AlarmWake: room.Called,
		EvictionRefusedMonoMs: room.Use.RefusedMonoMs, LastUsedMonoMs: room.Use.LastMonoMs,
		LastUsedRequest: room.Use.LastRequest, LocalRequestCount: room.Use.Requests,
	}
	if evicted, ok := eviction(room.Phase); ok {
		facts.EvictRebalance = evicted.Rebalance
	}
	if run, ok := runOf(room.Phase); ok {
		facts.Isolate, facts.Generation = run.Heap, run.Version
	}
	if now, ok := running(room.Phase); ok {
		if saves, some := now.Saves.Get(); some {
			facts.Saves = option.Some(core.SavesFacts{Position: saves.Position})
		}
		for socket, kind := range now.Live.All() {
			facts.Websockets = append(facts.Websockets, core.SocketFacts{Id: socket, Kind: kind.kind()})
		}
	}
	for socket := range room.Asleep.All() {
		facts.Websockets = append(facts.Websockets, core.SocketFacts{Id: socket, Kind: core.WebSocketKindHibernatable})
	}
	slices.SortFunc(facts.Websockets, func(a, b core.SocketFacts) int { return cmp.Compare(a.Id, b.Id) })
	switch alarm := room.Alarm.(type) {
	case NoAlarm:
	case Armed:
		facts.Armed = option.Some(core.ArmedFacts{AtMs: alarm.AtMs, Generation: alarm.Timer, Covered: alarm.Covered})
	case Firing:
		shown := core.FiringFacts{Op: alarm.Op, AtMs: alarm.Was.AtMs, Generation: alarm.Was.Timer, Covered: alarm.Was.Covered}
		if next, staged := alarm.Staged.Get(); staged {
			shown.Observed, shown.ObservedCovered = option.Some(next.Alarm), next.Covered
		}
		facts.Firing = option.Some(shown)
	}
	t.showMarks(&facts, room.Phase)
	return facts
}

func (t *Table) showMarks(facts *core.CellFacts, phase Phase) {
	swaps := func(via Via) bool { return !isCold(via) }
	switch p := phase.(type) {
	case WaitingActivation:
		facts.QueuedGeneration = p.Watch
		switch start := p.Start.(type) {
		case ReadOwner:
			facts.WaitingToReadOwner = true
		case Resume:
			facts.WaitingToRestore = option.Some(core.RestoreSpec{Epoch: start.Epoch, ResumeLocal: true})
		}
	case WaitingCapacity:
		facts.QueuedGeneration = p.Watch
		switch next := p.Next.(type) {
		case Claim:
			facts.WaitingForClaim = option.Some(next.Claim)
		case Restore:
			facts.WaitingForRestore = option.Some(next.Spec)
			facts.RestoreOwed = t.asleep(next.Spec).OwesRestore
		}
	case Restoring:
		facts.RestoreOwed = t.asleep(p.Spec).OwesRestore
	case Starting:
		facts.Swapping = swaps(p.Via)
	case Publishing:
		facts.Swapping = swaps(p.Via)
	case Cleaning:
		_, facts.Swapping = p.Stop.(Swap)
	case Quiescing:
		facts.Quiescing = true
	case Swapping:
		facts.Quiescing, facts.Swapping, facts.SwapCancelled = true, true, p.Cut
	case Dormant:
		facts.RestoreOwed = p.OwesRestore
	case HandingOff:
		facts.Handoff = true
	case Adopting:
		facts.Handoff = p.Rebalance
	case Inactive, ReadingOwner, ReadingNodeLease, RecoveringOwnerLog, WaitingOwnerLogRecovery, ReadingCapacity,
		Acquiring, ReconcilingAcquire, Resident, EnsuringDurability, Remote, Fenced:
	}
}

func (t *Table) shownLists() core.CellListFacts {
	l := &t.lists
	shown := core.CellListFacts{
		Quiescing: append(l.quiescing.Keys(), l.swapping.Keys()...),
		Releasing: l.releasing.Keys(), Adopting: l.adopting.Keys(), Resuming: l.resuming.Keys(), Confirming: l.confirming.Keys(),
		ActivationQueue: t.QueuedForStart(), CapacityQueue: t.QueuedForPlace(),
		ActivationPermits: l.startPlaces.Keys(), EvictionPermits: l.evicting.Keys(),
		TimedOutStarts: l.timedOutStarts.Keys(), Occupied: l.places,
	}
	slices.Sort(shown.Quiescing)
	for op, id := range l.ops.Range() {
		shown.Ops = append(shown.Ops, core.OpFacts{Op: op, Cell: id})
		room, _ := t.Room(id)
		evicted, ok := eviction(room.Phase)
		if ok && phaseOp(room.Phase) == option.Some(op) && len(evicted.Notify) > 0 {
			shown.EvictionNotify = append(shown.EvictionNotify, core.NotifyFacts{Op: op, Requests: evicted.Notify})
		}
	}
	return shown
}
