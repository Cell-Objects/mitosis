package cells

import (
	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
)

func (r Room) Deadlines(id core.CellId, yield func(core.Deadline) bool) bool {
	give := func(kind core.DeadlineKind, of core.CellId, number option.Opt[uint64]) bool {
		timer, some := number.Get()
		return !some || yield(core.Deadline{Kind: kind, Cell: of, ID: timer})
	}
	alarm, run := option.None[uint64](), option.None[core.OpId]()
	switch a := r.Alarm.(type) {
	case NoAlarm:
	case Armed:
		alarm = option.Some(a.Timer)
	case Firing:
		run = option.Some(a.Op)
	}
	queue, retry := waitTimers(r.Phase)
	return give(core.DeadlineCellAlarm, id, alarm) &&
		give(core.DeadlineQueuedActivation, id, queue) &&
		give(core.DeadlineOwnerLogRetry, id, retry) &&
		give(core.DeadlineOperation, "", limitedOp(r.Phase)) &&
		give(core.DeadlineOperation, "", r.ReleaseOp()) &&
		give(core.DeadlineOperation, "", run)
}

func waitTimers(phase Phase) (queue, retry option.Opt[uint64]) {
	switch p := phase.(type) {
	case WaitingActivation:
		return p.Watch, option.None[uint64]()
	case WaitingCapacity:
		return p.Watch, option.None[uint64]()
	case WaitingOwnerLogRecovery:
		return option.None[uint64](), option.Some(p.Timer)
	case Inactive, ReadingOwner, ReadingNodeLease, RecoveringOwnerLog, ReadingCapacity, Acquiring, ReconcilingAcquire,
		Restoring, Starting, Publishing, Resident, Quiescing, Swapping, EnsuringDurability, Cleaning, Dormant,
		HandingOff, Adopting, Remote, Fenced:
		return option.None[uint64](), option.None[uint64]()
	}
	panic("cells: unknown Phase")
}

func limitedOp(phase Phase) option.Opt[core.OpId] {
	switch p := phase.(type) {
	case Restoring, Cleaning:
		return option.None[core.OpId]()
	case Starting:
		if p.TimedOut {
			return option.None[core.OpId]()
		}
		return option.Some(p.Op)
	case Inactive, WaitingActivation, ReadingOwner, ReadingNodeLease, RecoveringOwnerLog, WaitingOwnerLogRecovery,
		ReadingCapacity, WaitingCapacity, Acquiring, ReconcilingAcquire, Publishing, Resident, Quiescing, Swapping,
		EnsuringDurability, Dormant, HandingOff, Adopting, Remote, Fenced:
		return phaseOp(phase)
	}
	panic("cells: unknown Phase")
}
