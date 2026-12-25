package cells

import (
	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
)

func (r Room) Program() (Run, bool) {
	now, ok := running(r.Phase)
	return now.Run, ok
}

func (r Room) Serves() (Run, bool) {
	now, ok := stays(r.Phase)
	return now.Run, ok
}

func (r Room) OnEngine() (Run, bool) { return runOf(r.Phase) }

func (r Room) Owned() option.Opt[core.Epoch] { return ownedEpoch(r.Phase) }

func (r Room) Held() option.Opt[core.Epoch] { return heldEpoch(r.Phase) }

func (r Room) LostHere() bool { return lostHere(r.Phase) }

func (r Room) Recoveries() uint32 { return recoveries(r.Phase) }

func (r Room) LiveSockets() LiveSockets { return r.live() }

func (r Room) Wanted(requestsWait bool) bool {
	return requestsWait || r.Called || confirms(r.Phase) || resumes(r.Phase)
}

func (r Room) StaysInQueue() bool {
	return confirms(r.Phase) || r.Called && lostHere(r.Phase)
}

func (r Room) MaySetOut() bool {
	switch r.Phase.(type) {
	case Inactive, Remote, Dormant:
		return true
	case WaitingActivation, ReadingOwner, ReadingNodeLease, RecoveringOwnerLog, WaitingOwnerLogRecovery,
		ReadingCapacity, WaitingCapacity, Acquiring, ReconcilingAcquire, Restoring, Starting, Publishing, Resident,
		Quiescing, Swapping, EnsuringDurability, Cleaning, HandingOff, Adopting, Fenced:
		return false
	}
	panic("cells: unknown Phase")
}

func (r Room) InQueue() (watch option.Opt[uint64], waits bool) {
	switch p := r.Phase.(type) {
	case WaitingActivation:
		return p.Watch, true
	case WaitingCapacity:
		return p.Watch, true
	case Inactive, ReadingOwner, ReadingNodeLease, RecoveringOwnerLog, WaitingOwnerLogRecovery, ReadingCapacity,
		Acquiring, ReconcilingAcquire, Restoring, Starting, Publishing, Resident, Quiescing, Swapping,
		EnsuringDurability, Cleaning, Dormant, HandingOff, Adopting, Remote, Fenced:
		return option.None[uint64](), false
	}
	panic("cells: unknown Phase")
}

func (r Room) OwnHint() bool {
	switch p := r.Phase.(type) {
	case Dormant:
		return true
	case Inactive:
		return p.LostHere
	case WaitingActivation, ReadingOwner, ReadingNodeLease, RecoveringOwnerLog, WaitingOwnerLogRecovery,
		ReadingCapacity, WaitingCapacity, Acquiring, ReconcilingAcquire, Restoring, Starting, Publishing, Resident,
		Quiescing, Swapping, EnsuringDurability, Cleaning, HandingOff, Adopting, Remote, Fenced:
		return false
	}
	panic("cells: unknown Phase")
}

func (r Room) LetsMessageIn(socket core.WebSocketId) bool {
	if swapping, swaps := r.Phase.(Swapping); swaps && swapping.Cut {
		return false
	}
	_, answers := stays(r.Phase)
	return answers && (r.live().Has(socket) || r.Asleep.Has(socket))
}

func (r Room) Unproven() (program Run, position uint64, some bool) {
	now, _ := stays(r.Phase)
	saves, some := now.Saves.Get()
	return now.Run, saves.Position, some
}

func (r Room) LetsGateIn() bool {
	switch p := r.Phase.(type) {
	case Resident:
		return true
	case Swapping:
		return !p.Cut
	case Quiescing, Inactive, WaitingActivation, ReadingOwner, ReadingNodeLease, RecoveringOwnerLog, WaitingOwnerLogRecovery,
		ReadingCapacity, WaitingCapacity, Acquiring, ReconcilingAcquire, Restoring, Starting, Publishing,
		EnsuringDurability, Cleaning, Dormant, HandingOff, Adopting, Remote, Fenced:
		return false
	}
	panic("cells: unknown Phase")
}

func (r Room) WasCut() bool {
	switch p := r.Phase.(type) {
	case Swapping:
		return p.Cut
	case Quiescing:
		return true
	case Resident, Inactive, WaitingActivation, ReadingOwner, ReadingNodeLease, RecoveringOwnerLog, WaitingOwnerLogRecovery,
		ReadingCapacity, WaitingCapacity, Acquiring, ReconcilingAcquire, Restoring, Starting, Publishing,
		EnsuringDurability, Cleaning, Dormant, HandingOff, Adopting, Remote, Fenced:
		return false
	}
	panic("cells: unknown Phase")
}

type OnAlarm interface{ isOnAlarm() }

type (
	RunsNow       struct{ Leaving bool }
	StartsFirst   struct{}
	WaitsForPhase struct{}
	NotOurs       struct{}
)

func (RunsNow) isOnAlarm()       {}
func (StartsFirst) isOnAlarm()   {}
func (WaitsForPhase) isOnAlarm() {}
func (NotOurs) isOnAlarm()       {}

func (r Room) OnAlarm() OnAlarm {
	switch p := r.Phase.(type) {
	case Resident:
		return RunsNow{}
	case Swapping:
		if p.Cut {
			return WaitsForPhase{}
		}
		return RunsNow{}
	case EnsuringDurability:
		return RunsNow{Leaving: true}
	case Dormant, Inactive:
		return StartsFirst{}
	case Remote:
		if p.Epoch > 0 {
			return NotOurs{}
		}
		return WaitsForPhase{}
	case Fenced:
		return NotOurs{}
	case Quiescing, WaitingActivation, ReadingOwner, ReadingNodeLease, RecoveringOwnerLog, WaitingOwnerLogRecovery,
		ReadingCapacity, WaitingCapacity, Acquiring, ReconcilingAcquire, Restoring, Starting, Publishing, Cleaning,
		HandingOff, Adopting:
		return WaitsForPhase{}
	}
	panic("cells: unknown Phase")
}

func (r Room) OnAlarmWhenNodeStops() OnAlarm {
	switch r.Phase.(type) {
	case Inactive, Dormant, Adopting, Remote, Fenced:
		return NotOurs{}
	case WaitingActivation, ReadingOwner, ReadingNodeLease, RecoveringOwnerLog, WaitingOwnerLogRecovery, ReadingCapacity,
		WaitingCapacity, Acquiring, ReconcilingAcquire, Restoring, Starting, Publishing, Resident, Quiescing, Swapping,
		EnsuringDurability, Cleaning, HandingOff:
		return WaitsForPhase{}
	}
	panic("cells: unknown Phase")
}

func (r Room) MovesAway() bool {
	switch r.Phase.(type) {
	case HandingOff, Adopting:
		return true
	case Inactive, WaitingActivation, ReadingOwner, ReadingNodeLease, RecoveringOwnerLog, WaitingOwnerLogRecovery,
		ReadingCapacity, WaitingCapacity, Acquiring, ReconcilingAcquire, Restoring, Starting, Publishing, Resident,
		Quiescing, Swapping, EnsuringDurability, Cleaning, Dormant, Remote, Fenced:
		return false
	}
	panic("cells: unknown Phase")
}

func (r Room) EndsWithEngine() bool {
	switch p := r.Phase.(type) {
	case Starting, Publishing, Resident, Quiescing, Swapping, EnsuringDurability:
		return true
	case Cleaning:
		switch p.Stop.(type) {
		case Swap:
			return true
		case Evict, CleanUp, Reset:
			return false
		}
		panic("cells: unknown Stop")
	case Inactive, WaitingActivation, ReadingOwner, ReadingNodeLease, RecoveringOwnerLog, WaitingOwnerLogRecovery,
		ReadingCapacity, WaitingCapacity, Acquiring, ReconcilingAcquire, Restoring, Dormant, HandingOff, Adopting, Remote,
		Fenced:
		return false
	}
	panic("cells: unknown Phase")
}

func (r Room) Eviction() (Eviction, bool) { return eviction(r.Phase) }

type OnEvict interface{ isOnEvict() }

type (
	NotInMemory struct{}
	MayLeave    struct{}
	Leaves      struct{ Op core.OpId }
	InBetween   struct{}
)

func (NotInMemory) isOnEvict() {}
func (MayLeave) isOnEvict()    {}
func (Leaves) isOnEvict()      {}
func (InBetween) isOnEvict()   {}

func (r Room) OnEvict(requestsWait bool) OnEvict {
	if requestsWait || r.ReleaseOp().IsSome() {
		return InBetween{}
	}
	switch p := r.Phase.(type) {
	case Inactive, Dormant, Remote:
		return NotInMemory{}
	case Resident:
		return MayLeave{}
	case EnsuringDurability:
		return Leaves{Op: p.Op}
	case Cleaning:
		switch p.Stop.(type) {
		case Evict:
			return Leaves{Op: p.Op}
		case CleanUp, Swap, Reset:
			return InBetween{}
		}
		panic("cells: unknown Stop")
	case WaitingActivation, ReadingOwner, ReadingNodeLease, RecoveringOwnerLog, WaitingOwnerLogRecovery,
		ReadingCapacity, WaitingCapacity, Acquiring, ReconcilingAcquire, Restoring, Starting, Publishing, Quiescing,
		Swapping, HandingOff, Adopting, Fenced:
		return InBetween{}
	}
	panic("cells: unknown Phase")
}

func (r Room) AnsweredWhenNodeStops() bool {
	switch p := r.Phase.(type) {
	case Dormant:
		return !p.OwesRestore
	case Inactive, Fenced:
		return false
	case WaitingActivation, ReadingOwner, ReadingNodeLease, RecoveringOwnerLog, WaitingOwnerLogRecovery,
		ReadingCapacity, WaitingCapacity, Acquiring, ReconcilingAcquire, Restoring, Starting, Publishing, Resident,
		Quiescing, Swapping, EnsuringDurability, Cleaning, HandingOff, Adopting, Remote:
		return true
	}
	panic("cells: unknown Phase")
}

func (r Room) Hibernates() bool {
	switch r.Phase.(type) {
	case Dormant, HandingOff:
		return r.Asleep.Len() > 0
	case Inactive, WaitingActivation, ReadingOwner, ReadingNodeLease, RecoveringOwnerLog, WaitingOwnerLogRecovery,
		ReadingCapacity, WaitingCapacity, Acquiring, ReconcilingAcquire, Restoring, Starting, Publishing, Resident,
		Quiescing, Swapping, EnsuringDurability, Cleaning, Adopting, Remote, Fenced:
		return false
	}
	panic("cells: unknown Phase")
}

func (r Room) AlarmAtMs() option.Opt[int64] {
	switch alarm := r.Alarm.(type) {
	case NoAlarm:
		return option.None[int64]()
	case Armed:
		return option.Some(alarm.AtMs)
	case Firing:
		return option.Some(alarm.Was.AtMs)
	}
	panic("cells: unknown Alarm")
}

func (r Room) Empty(requestsWait bool) bool {
	inactive, ok := r.Phase.(Inactive)
	_, noAlarm := r.Alarm.(NoAlarm)
	return ok && !inactive.LostHere && !requestsWait && !r.Called && noAlarm && r.Release.IsNone() && r.Asleep.Len() == 0
}
