package cells

import (
	"math"

	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
)

func (r Room) setOut() (road Road, lostHere bool, ok bool) {
	switch p := r.Phase.(type) {
	case Inactive:
		return Road{}, p.LostHere, true
	case Remote:
		return Road{}, false, true
	case Dormant:
		return Road{Held: option.Some(p.Epoch)}, r.Release.IsNone(), true
	case Cleaning:
		switch p.Stop.(type) {
		case Evict:
			return Road{Held: option.Some(p.Run.Epoch)}, r.Release.IsNone(), true
		case CleanUp, Swap, Reset:
			return Road{}, false, false
		}
		panic("cells: unknown Stop")
	case WaitingActivation:
		switch start := p.Start.(type) {
		case ReadOwner:
			return start.Road, start.LostHere, true
		case Resume:
			return Road{}, false, false
		}
		panic("cells: unknown Start")
	case ReadingOwner:
		return p.Road, p.LostHere, true
	case ReadingNodeLease:
		return p.Road, false, true
	case RecoveringOwnerLog:
		return p.Road, false, true
	case WaitingOwnerLogRecovery:
		return p.Road, false, true
	case ReadingCapacity:
		return p.Road, false, true
	case WaitingCapacity:
		switch next := p.Next.(type) {
		case Claim:
			return Road{Held: p.Held, Recoveries: next.Recoveries}, p.LostHere, true
		case Restore:
			return Road{}, false, false
		}
		panic("cells: unknown Next")
	case Acquiring:
		return p.Road, p.LostHere, true
	case ReconcilingAcquire:
		return p.Road, p.LostHere, true
	case Restoring, Starting, Publishing, Resident, Quiescing, Swapping, EnsuringDurability, HandingOff, Adopting,
		Fenced:
		return Road{}, false, false
	}
	panic("cells: unknown Phase")
}

func (t *Table) QueueForStart(id core.CellId, watch option.Opt[uint64]) bool {
	room, _ := t.Room(id)
	switch room.Phase.(type) {
	case Inactive, Remote, Dormant, Cleaning, WaitingOwnerLogRecovery:
	case WaitingActivation, ReadingOwner, ReadingNodeLease, RecoveringOwnerLog, ReadingCapacity, WaitingCapacity,
		Acquiring, ReconcilingAcquire, Restoring, Starting, Publishing, Resident, Quiescing, Swapping,
		EnsuringDurability, HandingOff, Adopting, Fenced:
		return false
	}
	road, lostHere, ok := room.setOut()
	if !ok {
		return false
	}
	return t.step(id, room, WaitingActivation{
		Seq: t.nextArrival(), Watch: watch, Start: ReadOwner{Road: road, LostHere: lostHere},
	})
}

func (t *Table) ReadOwner(id core.CellId, op core.OpId) bool {
	room, _ := t.Room(id)
	switch room.Phase.(type) {
	case Inactive, Remote, Dormant, Cleaning, WaitingOwnerLogRecovery, WaitingActivation, Acquiring:
	case ReadingOwner, ReadingNodeLease, RecoveringOwnerLog, ReadingCapacity, WaitingCapacity, ReconcilingAcquire,
		Restoring, Starting, Publishing, Resident, Quiescing, Swapping, EnsuringDurability, HandingOff, Adopting,
		Fenced:
		return false
	}
	road, lostHere, ok := room.setOut()
	if !ok {
		return false
	}
	return t.step(id, room, ReadingOwner{Op: op, Road: road, LostHere: lostHere, Confirm: confirms(room.Phase)})
}

func (t *Table) QueueToConfirm(id core.CellId, watch option.Opt[uint64]) bool {
	room, known := t.Room(id)
	if known {
		return false
	}
	return t.step(id, room, WaitingActivation{Seq: t.nextArrival(), Watch: watch, Start: ReadOwner{Confirm: true}})
}

func (t *Table) ConfirmedHere(op core.OpId, epoch core.Epoch) bool {
	id, room := t.asked(op)
	if reading, ok := room.Phase.(ReadingOwner); !ok || !reading.Confirm {
		return false
	}
	return t.step(id, room, Dormant{Epoch: epoch})
}

func (t *Table) QueueToResume(id core.CellId, epoch core.Epoch, watch option.Opt[uint64]) bool {
	room, known := t.Room(id)
	if known {
		return false
	}
	return t.step(id, room, WaitingActivation{Seq: t.nextArrival(), Watch: watch, Start: Resume{Epoch: epoch}})
}

func (t *Table) ReadLease(id core.CellId, op core.OpId, owner core.OwnerRecord, issuedMs, issuedMonoMs uint64) bool {
	room, _ := t.Room(id)
	road, ok := room.roadFromOwner()
	if !ok {
		return false
	}
	return t.step(id, room, ReadingNodeLease{Op: op, Owner: owner, IssuedMs: issuedMs, IssuedMonoMs: issuedMonoMs, Road: road})
}

func (t *Table) ReadCapacity(id core.CellId, op core.OpId, claim core.Claim, issuedMonoMs uint64) bool {
	room, _ := t.Room(id)
	road, ok := room.roadFromOwner()
	if lease, isLease := room.Phase.(ReadingNodeLease); isLease {
		road, ok = lease.Road, true
	}
	if log, isLog := room.Phase.(RecoveringOwnerLog); isLog {
		road, ok = Road{Held: log.Road.Held}, true
	}
	if !ok {
		return false
	}
	return t.step(id, room, ReadingCapacity{Op: op, Claim: claim, IssuedMonoMs: issuedMonoMs, Road: road})
}

func (r Room) roadFromOwner() (Road, bool) {
	switch p := r.Phase.(type) {
	case ReadingOwner:
		return p.Road, true
	case ReconcilingAcquire:
		return p.Road, true
	case Inactive, WaitingActivation, ReadingNodeLease, RecoveringOwnerLog, WaitingOwnerLogRecovery, ReadingCapacity,
		WaitingCapacity, Acquiring, Restoring, Starting, Publishing, Resident, Quiescing, Swapping,
		EnsuringDurability, Cleaning, Dormant, HandingOff, Adopting, Remote, Fenced:
		return Road{}, false
	}
	panic("cells: unknown Phase")
}

func (t *Table) RecoverLog(id core.CellId, op core.OpId, owner core.OwnerRecord) bool {
	room, _ := t.Room(id)
	road, ok := room.roadFromOwner()
	if reading, isReading := room.Phase.(ReadingNodeLease); isReading {
		road, ok = reading.Road, true
	}
	if !ok {
		return false
	}
	return t.step(id, room, RecoveringOwnerLog{Op: op, Owner: owner, Road: road})
}

func (t *Table) RecoveryFailed(op core.OpId, timer uint64) bool {
	id, room := t.asked(op)
	recovering, ok := room.Phase.(RecoveringOwnerLog)
	if !ok {
		return false
	}
	road := recovering.Road
	if road.Recoveries < math.MaxUint32 {
		road.Recoveries++
	}
	return t.step(id, room, WaitingOwnerLogRecovery{Timer: timer, Road: road})
}

func (t *Table) WaitToClaim(id core.CellId, claim core.Claim, watch option.Opt[uint64]) bool {
	room, _ := t.Room(id)
	if _, waits := room.Phase.(WaitingCapacity); waits {
		return false
	}
	road, lostHere, ok := t.roadToClaim(room, claim)
	if !ok {
		return false
	}
	return t.step(id, room, WaitingCapacity{
		Seq: t.nextArrival(), Watch: watch, Held: road.Held, LostHere: lostHere,
		Next: Claim{Claim: claim, Recoveries: road.Recoveries},
	})
}

func (t *Table) Claim(id core.CellId, op core.OpId, claim core.Claim, dormant bool) bool {
	room, _ := t.Room(id)
	road, lostHere, ok := t.roadToClaim(room, claim)
	if !ok {
		return false
	}
	room.ReleaseIsOld = room.Release.IsSome()
	return t.step(id, room, Acquiring{Op: op, Claim: claim, Dormant: dormant, Road: road, LostHere: lostHere})
}

func (t *Table) roadToClaim(room Room, claim core.Claim) (road Road, lostHere bool, ok bool) {
	switch room.Phase.(type) {
	case ReadingOwner, ReadingNodeLease, RecoveringOwnerLog, ReadingCapacity, WaitingCapacity, ReconcilingAcquire:
	case Inactive, WaitingActivation, WaitingOwnerLogRecovery, Acquiring, Restoring, Starting, Publishing, Resident,
		Quiescing, Swapping, EnsuringDurability, Cleaning, Dormant, HandingOff, Adopting, Remote, Fenced:
		return Road{}, false, false
	}
	road, _, ok = room.setOut()
	if _, recovered := room.Phase.(RecoveringOwnerLog); recovered {
		road.Recoveries = 0
	}
	return road, t.namesHere(room, claim.Prior), ok
}

func (t *Table) isHere(node option.Opt[core.NodeId]) bool { return node == option.Some(t.node) }

func (t *Table) namesHere(room Room, owner option.Opt[core.NodeId]) bool {
	return t.isHere(owner) && room.Release.IsNone()
}

func (t *Table) ClaimUnclear(op, reread core.OpId) bool {
	id, room := t.asked(op)
	p, ok := room.Phase.(Acquiring)
	if !ok {
		return false
	}
	claim := p.Claim
	claim.Reconciles++
	return t.step(id, room, ReconcilingAcquire{Op: reread, Claim: claim, Dormant: p.Dormant, Road: p.Road, LostHere: p.LostHere})
}

func (r Room) ClaimIsUnclear() bool { _, unclear := r.Phase.(ReconcilingAcquire); return unclear }

func (t *Table) ClaimLost(id core.CellId) bool {
	room, _ := t.Room(id)
	if _, claims := claimOf(room.Phase); !claims {
		return false
	}
	return t.step(id, room, Inactive{LostHere: true})
}

func (t *Table) RecordNames(id core.CellId, owner option.Opt[core.NodeId]) bool {
	room, _ := t.Room(id)
	switch p := room.Phase.(type) {
	case ReadingOwner:
		p.LostHere = t.namesHere(room, owner)
		return t.step(id, room, p)
	case ReconcilingAcquire:
		p.LostHere = t.namesHere(room, owner)
		return t.step(id, room, p)
	case Inactive, WaitingActivation, ReadingNodeLease, RecoveringOwnerLog, WaitingOwnerLogRecovery, ReadingCapacity,
		WaitingCapacity, Acquiring, Restoring, Starting, Publishing, Resident, Quiescing, Swapping, EnsuringDurability,
		Cleaning, Dormant, HandingOff, Adopting, Remote, Fenced:
		return false
	}
	panic("cells: unknown Phase")
}

func (t *Table) ClaimLandedAsleep(op core.OpId) (core.RestoreSpec, bool) {
	id, room := t.asked(op)
	claim, ok := claimOf(room.Phase)
	if !ok {
		return core.RestoreSpec{}, false
	}
	spec := landed(claim)
	return spec, t.step(id, room, t.asleep(spec))
}

func claimOf(phase Phase) (core.Claim, bool) {
	switch p := phase.(type) {
	case Acquiring:
		return p.Claim, true
	case ReconcilingAcquire:
		return p.Claim, true
	case Inactive, WaitingActivation, ReadingOwner, ReadingNodeLease, RecoveringOwnerLog, WaitingOwnerLogRecovery,
		ReadingCapacity, WaitingCapacity, Restoring, Starting, Publishing, Resident, Quiescing, Swapping,
		EnsuringDurability, Cleaning, Dormant, HandingOff, Adopting, Remote, Fenced:
		return core.Claim{}, false
	}
	panic("cells: unknown Phase")
}

func landed(claim core.Claim) core.RestoreSpec {
	_, fresh := claim.Guard.(core.CasGuardAbsent)
	return core.RestoreSpec{Epoch: claim.Epoch, Fresh: fresh, TookOver: claim.Takeover, Prior: claim.Prior}
}

func (t *Table) asleep(spec core.RestoreSpec) Dormant {
	return Dormant{Epoch: spec.Epoch, OwesRestore: t.isHere(spec.Prior)}
}

func (t *Table) WaitToRestore(id core.CellId, watch option.Opt[uint64]) (core.RestoreSpec, bool) {
	room, _ := t.Room(id)
	spec, ok := toRestore(room.Phase)
	if _, waits := room.Phase.(WaitingCapacity); waits || !ok {
		return core.RestoreSpec{}, false
	}
	return spec, t.step(id, room, WaitingCapacity{
		Seq: t.nextArrival(), Watch: watch, Held: heldEpoch(room.Phase), LostHere: lostHere(room.Phase),
		Next: Restore{Spec: spec},
	})
}

func (t *Table) Restore(id core.CellId, op core.OpId) (core.RestoreSpec, bool) {
	room, _ := t.Room(id)
	spec, ok := toRestore(room.Phase)
	if !ok {
		return core.RestoreSpec{}, false
	}
	return spec, t.step(id, room, Restoring{Op: op, Spec: spec})
}

func toRestore(phase Phase) (core.RestoreSpec, bool) {
	switch p := phase.(type) {
	case WaitingActivation:
		switch start := p.Start.(type) {
		case Resume:
			return core.RestoreSpec{Epoch: start.Epoch, ResumeLocal: true}, true
		case ReadOwner:
			return core.RestoreSpec{}, false
		}
		panic("cells: unknown Start")
	case WaitingCapacity:
		switch next := p.Next.(type) {
		case Restore:
			return next.Spec, true
		case Claim:
			return core.RestoreSpec{}, false
		}
		panic("cells: unknown Next")
	case Acquiring, ReconcilingAcquire:
		claim, _ := claimOf(phase)
		return landed(claim), true
	case Inactive, ReadingOwner, ReadingNodeLease, RecoveringOwnerLog, WaitingOwnerLogRecovery, ReadingCapacity,
		Restoring, Starting, Publishing, Resident, Quiescing, Swapping, EnsuringDurability, Cleaning, Dormant,
		HandingOff, Adopting, Remote, Fenced:
		return core.RestoreSpec{}, false
	}
	panic("cells: unknown Phase")
}

func (t *Table) Watch(id core.CellId, timer uint64) bool {
	room, _ := t.Room(id)
	switch p := room.Phase.(type) {
	case WaitingActivation:
		p.Watch = option.Some(timer)
		return t.step(id, room, p)
	case WaitingCapacity:
		p.Watch = option.Some(timer)
		return t.step(id, room, p)
	case Inactive, ReadingOwner, ReadingNodeLease, RecoveringOwnerLog, WaitingOwnerLogRecovery, ReadingCapacity,
		Acquiring, ReconcilingAcquire, Restoring, Starting, Publishing, Resident, Quiescing, Swapping,
		EnsuringDurability, Cleaning, Dormant, HandingOff, Adopting, Remote, Fenced:
		return false
	}
	panic("cells: unknown Phase")
}

func (t *Table) Settle(id core.CellId) bool {
	room, _ := t.Room(id)
	switch p := room.Phase.(type) {
	case WaitingActivation:
		switch start := p.Start.(type) {
		case ReadOwner:
			return t.step(id, room, Inactive{LostHere: start.LostHere})
		case Resume:
			return t.step(id, room, Dormant{Epoch: start.Epoch})
		}
		panic("cells: unknown Start")
	case WaitingCapacity:
		switch next := p.Next.(type) {
		case Claim:
			return t.step(id, room, Inactive{LostHere: p.LostHere})
		case Restore:
			return t.step(id, room, t.asleep(next.Spec))
		}
		panic("cells: unknown Next")
	case Restoring:
		return t.step(id, room, t.asleep(p.Spec))
	case ReadingOwner, ReadingNodeLease, RecoveringOwnerLog, WaitingOwnerLogRecovery, ReadingCapacity, Acquiring,
		ReconcilingAcquire:
		return t.step(id, room, Inactive{LostHere: lostHere(room.Phase)})
	case Inactive, Starting, Publishing, Resident, Quiescing, Swapping, EnsuringDurability, Cleaning, Dormant,
		HandingOff, Adopting, Remote, Fenced:
		return false
	}
	panic("cells: unknown Phase")
}

func (t *Table) Route(id core.CellId, to Remote) bool {
	room, _ := t.Room(id)
	switch room.Phase.(type) {
	case ReadingOwner, ReconcilingAcquire, ReadingNodeLease, ReadingCapacity:
		return t.step(id, room, to)
	case Inactive, WaitingActivation, RecoveringOwnerLog, WaitingOwnerLogRecovery, WaitingCapacity, Acquiring,
		Restoring, Starting, Publishing, Resident, Quiescing, Swapping, EnsuringDurability, Cleaning, Dormant,
		HandingOff, Adopting, Remote, Fenced:
		return false
	}
	panic("cells: unknown Phase")
}

func (t *Table) RouteFailed(id core.CellId, node core.NodeId, epoch core.Epoch) (Remote, bool) {
	room, _ := t.Room(id)
	remote, ok := room.Phase.(Remote)
	if !ok || remote.Node != node || remote.Epoch != epoch {
		return Remote{}, false
	}
	return remote, t.step(id, room, Inactive{})
}
