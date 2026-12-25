package cells

import (
	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
)

type Counts struct {
	Quiescing, Swapping, Releasing, Adopting, Resuming, Confirming, QueuedForStart uint
}

func (t *Table) Counts() Counts {
	l := &t.lists
	return Counts{
		Quiescing: uint(l.quiescing.Len()), Swapping: uint(l.swapping.Len()),
		Releasing: uint(l.releasing.Len()), Adopting: uint(l.adopting.Len()),
		Resuming: uint(l.resuming.Len()), Confirming: uint(l.confirming.Len()),
		QueuedForStart: uint(l.activationQueue.Len()),
	}
}

func (r Room) Stays() bool {
	_, ok := stays(r.Phase)
	return ok
}

func (r Room) OwesRestore() bool {
	dormant, ok := r.Phase.(Dormant)
	return ok && dormant.OwesRestore
}

func (r Room) ChangesVersion() bool {
	switch p := r.Phase.(type) {
	case Swapping:
		return true
	case Cleaning:
		_, swap := p.Stop.(Swap)
		return swap
	case Starting:
		return !isCold(p.Via)
	case Publishing:
		return !isCold(p.Via)
	case Inactive, WaitingActivation, ReadingOwner, ReadingNodeLease, RecoveringOwnerLog, WaitingOwnerLogRecovery,
		ReadingCapacity, WaitingCapacity, Acquiring, ReconcilingAcquire, Restoring, Resident, Quiescing,
		EnsuringDurability, Dormant, HandingOff, Adopting, Remote, Fenced:
		return false
	}
	panic("cells: unknown Phase")
}

func (r Room) NeedsProof() bool {
	now, _ := stays(r.Phase)
	return now.Saves.IsSome()
}

func (r Room) WaitsWithoutEnd() bool {
	switch p := r.Phase.(type) {
	case WaitingActivation:
		return p.Watch.IsNone()
	case WaitingCapacity:
		return p.Watch.IsNone()
	case Inactive, ReadingOwner, ReadingNodeLease, RecoveringOwnerLog, WaitingOwnerLogRecovery, ReadingCapacity,
		Acquiring, ReconcilingAcquire, Restoring, Starting, Publishing, Resident, Quiescing, Swapping,
		EnsuringDurability, Cleaning, Dormant, HandingOff, Adopting, Remote, Fenced:
		return false
	}
	panic("cells: unknown Phase")
}

func (r Room) Ops() (ops []core.OpId) {
	firing, fires := r.firing()
	for _, op := range []option.Opt[core.OpId]{phaseOp(r.Phase), r.ReleaseOp(), {Value: firing.Op, Ok: fires}} {
		if op, waits := op.Get(); waits {
			ops = append(ops, op)
		}
	}
	return ops
}
