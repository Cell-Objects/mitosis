package cells

import (
	"fmt"
	"slices"

	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
)

func Load(facts core.Facts) (*Table, []Leftover) {
	facts, left := clean(facts)
	t := New(facts.Node)
	l := loader{
		permits: map[core.CellId]bool{}, timedOut: map[core.OpId]bool{}, notify: map[core.OpId][]core.RequestId{},
		activation: map[core.CellId]uint64{}, capacity: map[core.CellId]uint64{},
	}
	for _, id := range facts.Lists.ActivationPermits {
		l.permits[id] = true
	}
	for _, op := range facts.Lists.TimedOutStarts {
		l.timedOut[op] = true
	}
	for _, evicted := range facts.Lists.EvictionNotify {
		l.notify[evicted.Op] = evicted.Requests
	}
	for _, id := range facts.Lists.ActivationQueue {
		l.activation[id] = t.nextArrival()
	}
	for _, id := range facts.Lists.CapacityQueue {
		l.capacity[id] = t.nextArrival()
	}
	for _, room := range facts.Cells {
		loaded, problem := l.room(room)
		if problem != "" {
			left = append(left, Leftover{Room: room.Id, Row: Unlisted, Words: problem})
		}
		t.set(room.Id, loaded)
	}
	return t, left
}

type loader struct {
	permits              map[core.CellId]bool
	timedOut             map[core.OpId]bool
	notify               map[core.OpId][]core.RequestId
	activation, capacity map[core.CellId]uint64
}

func (l loader) room(facts core.CellFacts) (Room, string) {
	phase, problem := l.phase(facts)
	room := Room{
		Phase: phase, Release: facts.Releasing, Alarm: loadAlarm(facts), AlarmSource: facts.AlarmSource, Called: facts.AlarmWake,
		Use: Use{
			LastMonoMs: facts.LastUsedMonoMs, LastRequest: facts.LastUsedRequest, Requests: facts.LocalRequestCount,
			RefusedMonoMs: facts.EvictionRefusedMonoMs,
		},
	}
	if _, moving := phase.(HandingOff); moving {
		room.Release = option.None[core.OpId]()
	}
	for _, socket := range facts.Websockets {
		if socket.Kind == core.WebSocketKindHibernatable {
			room.Asleep.ids.Insert(socket.Id)
		}
	}
	return room, problem
}

func loadAlarm(facts core.CellFacts) Alarm {
	if armed, ok := facts.Armed.Get(); ok {
		return Armed{AtMs: armed.AtMs, Timer: armed.Generation, Covered: armed.Covered}
	}
	firing, ok := facts.Firing.Get()
	if !ok {
		return NoAlarm{}
	}
	loaded := Firing{Op: firing.Op, Was: Armed{AtMs: firing.AtMs, Timer: firing.Generation, Covered: firing.Covered}}
	if next, staged := firing.Observed.Get(); staged {
		loaded.Staged = option.Some(Staged{Alarm: next, Covered: firing.ObservedCovered})
	}
	return loaded
}

func (l loader) phase(facts core.CellFacts) (Phase, string) {
	road := Road{Held: facts.HeldEpoch, Recoveries: facts.OwnerLogRecoveryAttempts}
	switch p := facts.Phase.(type) {
	case core.PhaseInactive:
		return Inactive{LostHere: facts.LostHere}, ""
	case core.PhaseWaitingActivation:
		start, problem := loadStart(facts, road)
		return WaitingActivation{Seq: l.activation[facts.Id], Watch: facts.QueuedGeneration, Start: start}, problem
	case core.PhaseReadingOwner:
		return ReadingOwner{Op: p.Op, Road: road, LostHere: facts.LostHere, Confirm: facts.Confirming}, ""
	case core.PhaseReadingNodeLease:
		return ReadingNodeLease{Op: p.Op, Owner: p.Owner, IssuedMs: p.IssuedMs, IssuedMonoMs: p.IssuedMonoMs, Road: road}, ""
	case core.PhaseRecoveringOwnerLog:
		return RecoveringOwnerLog{Op: p.Op, Owner: p.Owner, Road: road}, ""
	case core.PhaseWaitingOwnerLogRecovery:
		return WaitingOwnerLogRecovery{Timer: p.Generation, Road: road}, ""
	case core.PhaseReadingCapacity:
		return ReadingCapacity{Op: p.Op, Claim: p.Claim, IssuedMonoMs: p.IssuedMonoMs, Road: road}, ""
	case core.PhaseWaitingCapacity:
		next, problem := loadNext(facts)
		return WaitingCapacity{
			Seq: l.capacity[facts.Id], Watch: facts.QueuedGeneration, Held: facts.HeldEpoch, LostHere: facts.LostHere, Next: next,
		}, problem
	case core.PhaseAcquiring:
		return Acquiring{Op: p.Op, Claim: p.Claim, Dormant: p.Dormant, Road: road, LostHere: facts.LostHere}, ""
	case core.PhaseReconcilingAcquire:
		return ReconcilingAcquire{Op: p.Op, Claim: p.Claim, Dormant: p.Dormant, Road: road, LostHere: facts.LostHere}, ""
	case core.PhaseRestoring:
		return Restoring{Op: p.Op, Spec: p.Spec}, ""
	case core.PhaseStarting:
		return Starting{Op: p.Op, Epoch: p.Epoch, Via: loadVia(facts), TimedOut: l.timedOut[p.Op]}, ""
	case core.PhasePublishing:
		return Publishing{Op: p.Op, Run: loadRun(facts, p.Epoch), Via: loadVia(facts)}, ""
	case core.PhaseEnsuringDurability:
		return EnsuringDurability{
			Op: p.Op, Running: loadRunning(facts, p.Epoch),
			Eviction: Eviction{Rebalance: facts.EvictRebalance, Notify: slices.Clone(l.notify[p.Op])},
		}, ""
	case core.PhaseCleaning:
		stop, problem := l.stop(facts, p)
		return Cleaning{Op: p.Op, Run: loadRun(facts, p.Epoch), Stop: stop}, problem
	case core.PhaseDormant:
		if release, ok := facts.Releasing.Get(); ok && facts.Handoff {
			return HandingOff{Op: release, Epoch: p.Epoch}, ""
		}
		return Dormant{Epoch: p.Epoch, OwesRestore: facts.RestoreOwed}, ""
	case core.PhaseAdopting:
		return Adopting{Op: p.Op, ReleasedEpoch: p.ReleasedEpoch, Rebalance: facts.Handoff}, ""
	case core.PhaseResident:
		switch now := loadRunning(facts, p.Epoch); {
		case facts.Swapping:
			return Swapping{Running: now, Cut: facts.SwapCancelled}, ""
		case facts.Quiescing:
			return Quiescing{Running: now}, ""
		default:
			return Resident{Running: now}, ""
		}
	case core.PhaseRemote:
		return Remote{Node: p.Node, Addr: p.Addr, Epoch: p.Epoch, PeerProtocol: p.PeerProtocol, Cache: p.Cache}, ""
	case core.PhaseFenced:
		return Fenced{}, ""
	}
	panic("cells: unknown core.Phase")
}

func loadStart(facts core.CellFacts, road Road) (Start, string) {
	read := ReadOwner{Road: road, LostHere: facts.LostHere, Confirm: facts.Confirming}
	spec, resumes := facts.WaitingToRestore.Get()
	switch {
	case resumes && spec == (core.RestoreSpec{Epoch: spec.Epoch, ResumeLocal: true}):
		return Resume{Epoch: spec.Epoch}, ""
	case resumes:
		return Resume{Epoch: spec.Epoch}, fmt.Sprintf("it waits for a start with %+v", spec)
	case facts.WaitingToReadOwner:
		return read, ""
	default:
		return read, "it waits for a start, and nothing says what comes next"
	}
}

func loadNext(facts core.CellFacts) (Next, string) {
	if spec, ok := facts.WaitingForRestore.Get(); ok {
		return Restore{Spec: spec}, ""
	}
	claim, ok := facts.WaitingForClaim.Get()
	next := Claim{Claim: claim, Recoveries: facts.OwnerLogRecoveryAttempts}
	if !ok {
		return next, "it waits for a place, and nothing says what comes next"
	}
	return next, ""
}

func loadVia(facts core.CellFacts) Via {
	if facts.Swapping {
		return InPlace{}
	}
	return Cold{Resume: facts.ResumeDemand}
}

func (l loader) stop(facts core.CellFacts, phase core.PhaseCleaning) (Stop, string) {
	switch cause := phase.Cause.(type) {
	case core.StopCauseEvict:
		return Evict{Eviction: Eviction{Rebalance: cause.Rebalance, Notify: slices.Clone(l.notify[phase.Op])}}, ""
	case core.StopCauseCleanup:
		return CleanUp{Cold: l.permits[facts.Id]}, ""
	case core.StopCauseSwap:
		return Swap{}, ""
	case core.StopCauseReset:
		return Reset{}, ""
	case core.StopCauseFence:
		return Reset{}, "it stops because of a fence, which waits for no answer"
	}
	panic("cells: unknown core.StopCause")
}

func loadRun(facts core.CellFacts, epoch core.Epoch) Run {
	return Run{Epoch: epoch, Heap: facts.Isolate, Version: facts.Generation}
}

func loadRunning(facts core.CellFacts, epoch core.Epoch) Running {
	now := Running{Run: loadRun(facts, epoch)}
	if saves, ok := facts.Saves.Get(); ok {
		now.Saves = option.Some(Saves{Position: saves.Position})
	}
	for _, socket := range facts.Websockets {
		switch socket.Kind {
		case core.WebSocketKindRegular:
			now.Live.put(socket.Id, RegularSocket)
		case core.WebSocketKindOutbound:
			now.Live.put(socket.Id, OutboundSocket)
		case core.WebSocketKindHibernatable:
		}
	}
	return now
}
