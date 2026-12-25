package cells

import (
	"cmp"
	"strings"

	"github.com/Cell-Objects/mitosis-go/go/internal/core"
)

func evictsToday(phase core.Phase) bool {
	if cleaning, ok := phase.(core.PhaseCleaning); ok {
		_, evict := cleaning.Cause.(core.StopCauseEvict)
		return evict
	}
	_, ensuring := phase.(core.PhaseEnsuringDurability)
	return ensuring
}

func waitsToday(phase core.Phase) bool {
	_, activation := phase.(core.PhaseWaitingActivation)
	_, capacity := phase.(core.PhaseWaitingCapacity)
	return activation || capacity
}

func readsOwnerToday(phase core.Phase) bool {
	_, waits := phase.(core.PhaseWaitingActivation)
	_, reads := phase.(core.PhaseReadingOwner)
	return waits || reads
}

func onRoadToday(phase core.Phase) bool {
	switch phase.(type) {
	case core.PhaseWaitingActivation, core.PhaseReadingOwner, core.PhaseReadingNodeLease, core.PhaseRecoveringOwnerLog,
		core.PhaseWaitingOwnerLogRecovery, core.PhaseReadingCapacity, core.PhaseWaitingCapacity, core.PhaseAcquiring,
		core.PhaseReconcilingAcquire:
		return true
	case core.PhaseInactive, core.PhaseRestoring, core.PhaseStarting, core.PhasePublishing, core.PhaseEnsuringDurability,
		core.PhaseCleaning, core.PhaseDormant, core.PhaseAdopting, core.PhaseResident, core.PhaseRemote, core.PhaseFenced:
		return false
	}
	panic("cells: unknown core.Phase")
}

func answersToday(phase core.Phase) bool {
	_, resident := phase.(core.PhaseResident)
	_, ensuring := phase.(core.PhaseEnsuringDurability)
	return resident || ensuring
}

func hasProgramToday(phase core.Phase) bool {
	_, publishing := phase.(core.PhasePublishing)
	_, cleaning := phase.(core.PhaseCleaning)
	return answersToday(phase) || publishing || cleaning
}

func claimToday(room core.CellFacts) (core.Claim, bool) {
	if acquiring, ok := room.Phase.(core.PhaseAcquiring); ok {
		return acquiring.Claim, true
	}
	if reconciling, ok := room.Phase.(core.PhaseReconcilingAcquire); ok {
		return reconciling.Claim, true
	}
	return room.WaitingForClaim.Get()
}

func opsToday(room core.CellFacts) (ops []core.OpId) {
	if op, ok := phaseOpToday(room.Phase); ok {
		ops = append(ops, op)
	}
	if op, ok := room.Releasing.Get(); ok {
		ops = append(ops, op)
	}
	if firing, ok := room.Firing.Get(); ok {
		ops = append(ops, firing.Op)
	}
	return ops
}

func phaseOpToday(phase core.Phase) (core.OpId, bool) {
	switch p := phase.(type) {
	case core.PhaseReadingOwner:
		return p.Op, true
	case core.PhaseReadingNodeLease:
		return p.Op, true
	case core.PhaseRecoveringOwnerLog:
		return p.Op, true
	case core.PhaseReadingCapacity:
		return p.Op, true
	case core.PhaseAcquiring:
		return p.Op, true
	case core.PhaseReconcilingAcquire:
		return p.Op, true
	case core.PhaseRestoring:
		return p.Op, true
	case core.PhaseStarting:
		return p.Op, true
	case core.PhasePublishing:
		return p.Op, true
	case core.PhaseEnsuringDurability:
		return p.Op, true
	case core.PhaseCleaning:
		return p.Op, true
	case core.PhaseAdopting:
		return p.Op, true
	case core.PhaseInactive, core.PhaseWaitingActivation, core.PhaseWaitingOwnerLogRecovery, core.PhaseWaitingCapacity,
		core.PhaseDormant, core.PhaseResident, core.PhaseRemote, core.PhaseFenced:
		return 0, false
	}
	panic("cells: unknown core.Phase")
}

func byId(room core.CellFacts, id core.CellId) int { return strings.Compare(room.Id, id) }

func compareOps(a, b core.OpId) int { return cmp.Compare(a, b) }
