package cells

import (
	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
)

func (t *Table) Release(id core.CellId, op core.OpId) (core.Epoch, bool) {
	room, _ := t.Room(id)
	dormant, ok := room.Phase.(Dormant)
	if !ok || dormant.OwesRestore {
		return 0, false
	}
	room.Release, room.ReleaseIsOld = option.Some(op), false
	t.set(id, room)
	return dormant.Epoch, true
}

func (t *Table) HandOff(id core.CellId, op core.OpId) (core.Epoch, bool) {
	room, _ := t.Room(id)
	dormant, _ := room.Phase.(Dormant)
	if !room.releasable() {
		return 0, false
	}
	return dormant.Epoch, t.step(id, room, HandingOff{Op: op, Epoch: dormant.Epoch})
}

func (t *Table) NotReleased(op core.OpId) bool {
	_, asked, _ := t.WaitsFor(op)
	id, room, ok := t.releasedBy(op)
	if !ok {
		return false
	}
	if !asked.ReleaseIsOld {
		room.Phase = t.notReleased(room.Phase)
	}
	t.set(id, room)
	return true
}

func (t *Table) notReleased(phase Phase) Phase {
	switch p := phase.(type) {
	case HandingOff:
		return Dormant{Epoch: p.Epoch}
	case Inactive:
		p.LostHere = true
		return p
	case WaitingActivation:
		if start, reads := p.Start.(ReadOwner); reads {
			start.LostHere = true
			p.Start = start
		}
		return p
	case ReadingOwner:
		p.LostHere = true
		return p
	case WaitingCapacity:
		if next, claims := p.Next.(Claim); claims {
			p.LostHere = t.isHere(next.Claim.Prior)
		}
		return p
	case ReadingNodeLease, RecoveringOwnerLog, WaitingOwnerLogRecovery, ReadingCapacity, Acquiring, ReconcilingAcquire,
		Restoring, Starting, Publishing, Resident, Quiescing, Swapping, EnsuringDurability, Cleaning, Dormant, Adopting,
		Remote, Fenced:
		return phase
	}
	panic("cells: unknown Phase")
}

func (t *Table) Released(op core.OpId) bool {
	id, room, ok := t.releasedBy(op)
	if !ok {
		return false
	}
	switch room.Phase.(type) {
	case Dormant, HandingOff:
		room.Phase = Inactive{}
	case Inactive, WaitingActivation, ReadingOwner, ReadingNodeLease, RecoveringOwnerLog, WaitingOwnerLogRecovery,
		ReadingCapacity, WaitingCapacity, Acquiring, ReconcilingAcquire, Restoring, Starting, Publishing, Resident,
		Quiescing, Swapping, EnsuringDurability, Cleaning, Adopting, Remote, Fenced:
	}
	t.set(id, room)
	return true
}

func (t *Table) ReleasedToAdopt(op, adopt core.OpId) (core.Epoch, bool) {
	id, room, ok := t.releasedBy(op)
	if !ok {
		return 0, false
	}
	switch p := room.Phase.(type) {
	case Dormant:
		return p.Epoch, t.step(id, room, Adopting{Op: adopt, ReleasedEpoch: p.Epoch})
	case HandingOff:
		return p.Epoch, t.step(id, room, Adopting{Op: adopt, ReleasedEpoch: p.Epoch, Rebalance: true})
	case Inactive, WaitingActivation, ReadingOwner, ReadingNodeLease, RecoveringOwnerLog, WaitingOwnerLogRecovery,
		ReadingCapacity, WaitingCapacity, Acquiring, ReconcilingAcquire, Restoring, Starting, Publishing, Resident,
		Quiescing, Swapping, EnsuringDurability, Cleaning, Adopting, Remote, Fenced:
		return 0, false
	}
	panic("cells: unknown Phase")
}

func (t *Table) releasedBy(op core.OpId) (core.CellId, Room, bool) {
	id, room, waits := t.WaitsFor(op)
	if !waits || room.ReleaseOp() != option.Some(op) {
		return "", newRoom(), false
	}
	room.Release, room.ReleaseIsOld = option.None[core.OpId](), false
	return id, room, true
}

func (t *Table) Adopted(op core.OpId, by Remote) bool {
	id, room := t.asked(op)
	if _, ok := room.Phase.(Adopting); !ok {
		return false
	}
	return t.step(id, room, by)
}

func (t *Table) NotAdopted(op core.OpId) bool {
	id, room := t.asked(op)
	if _, ok := room.Phase.(Adopting); !ok {
		return false
	}
	return t.step(id, room, Inactive{})
}
