package actor

import (
	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/arith"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
)

type routeStage uint8

const (
	stageOwnershipRead routeStage = iota
	stageNodeLeaseLookup
	stageCapacityLookup
	stageOwnershipAcquire
	stageRestore
	stageIsolateStartup
	stageRegistryInsert
	stageCount
)

type stageTiming struct {
	cell      string
	stage     routeStage
	elapsedUs uint64
}

type routeTiming struct {
	startedMonoMs      uint64
	activationStarted  bool
	slotWaitUs         uint64
	capacityWaitMonoMs option.Opt[uint64]
	capacityWaitUs     uint64
	stages             [stageCount]uint64
	fresh              option.Opt[bool]
}

func (a *Actor) beginRouteIfCold(cell string) {
	phase, _ := a.state.Phase(cell)
	switch phase.(type) {
	case core.PhaseResident, core.PhaseEnsuringDurability, core.PhaseRemote:
		return
	case nil, core.PhaseInactive, core.PhaseWaitingActivation, core.PhaseReadingOwner, core.PhaseReadingNodeLease,
		core.PhaseRecoveringOwnerLog, core.PhaseWaitingOwnerLogRecovery, core.PhaseReadingCapacity,
		core.PhaseWaitingCapacity, core.PhaseAcquiring, core.PhaseReconcilingAcquire, core.PhaseRestoring,
		core.PhaseStarting, core.PhasePublishing, core.PhaseCleaning, core.PhaseDormant, core.PhaseAdopting,
		core.PhaseFenced:
	}
	if a.routes[cell] == nil {
		a.routes[cell] = &routeTiming{startedMonoMs: a.monoMs()}
	}
}

func (a *Actor) routeEffectStarted(cell string) {
	timing := a.routes[cell]
	if timing == nil {
		return
	}
	if !timing.activationStarted {
		timing.activationStarted = true
		timing.slotWaitUs = elapsedUs(timing.startedMonoMs, a.monoMs())
	}
	timing.endCapacityWait(a.monoMs())
}

func (t *routeTiming) endCapacityWait(nowMonoMs uint64) {
	if started, ok := t.capacityWaitMonoMs.Get(); ok {
		t.capacityWaitUs = arith.SatAddU64(t.capacityWaitUs, elapsedUs(started, nowMonoMs))
		t.capacityWaitMonoMs = option.None[uint64]()
	}
}

func (a *Actor) observeCapacityWait(cell string) {
	timing := a.routes[cell]
	if timing == nil || timing.capacityWaitMonoMs.IsSome() {
		return
	}
	if phase, _ := a.state.Phase(cell); phase == core.Phase(core.PhaseWaitingCapacity{}) {
		timing.capacityWaitMonoMs = option.Some(a.monoMs())
	}
}

func (a *Actor) recordTiming(done stageTiming) {
	if timing := a.routes[done.cell]; timing != nil {
		timing.stages[done.stage] = arith.SatAddU64(timing.stages[done.stage], done.elapsedUs)
	}
}

func (a *Actor) finishRoute(cell, outcome, failurePhase, owner string, epoch uint64) {
	timing := a.routes[cell]
	if timing == nil {
		return
	}
	delete(a.routes, cell)
	timing.endCapacityWait(a.monoMs())
	a.log.Debug("cell route resolved", "event", "cell_route_timing", "outcome", outcome, "failure_phase", failurePhase,
		"scope", cell, "node", a.opts.Node, "region", a.opts.Region, "owner_node", owner, "epoch", epoch,
		"fresh", timing.fresh.UnwrapOr(false), "total_us", elapsedUs(timing.startedMonoMs, a.monoMs()),
		"ownership_read_us", timing.stages[stageOwnershipRead], "node_lease_lookup_us", timing.stages[stageNodeLeaseLookup],
		"capacity_lookup_us", timing.stages[stageCapacityLookup], "capacity_wait_us", timing.capacityWaitUs,
		"activation_slot_wait_us", timing.slotWaitUs, "ownership_acquire_us", timing.stages[stageOwnershipAcquire],
		"restore_us", timing.stages[stageRestore], "isolate_startup_us", timing.stages[stageIsolateStartup],
		"registry_insert_us", timing.stages[stageRegistryInsert])
}

type handoffPhase uint8

const (
	handoffDurability handoffPhase = iota
	handoffStop
	handoffRelease
	handoffAdopt
)

type handoffStep struct {
	cell          string
	phase         handoffPhase
	startedMonoMs uint64
}

type handoffTiming struct {
	nominatedMonoMs uint64
	quiesceUs       uint64
	phases          [handoffAdopt]uint64
}

func (a *Actor) beginHandoffStep(op core.OpId, cell string, phase handoffPhase) {
	if a.handoffs[cell] != nil {
		a.phaseOps[op] = handoffStep{cell: cell, phase: phase, startedMonoMs: a.monoMs()}
	}
}

func (a *Actor) closeHandoffStep(event core.Event) {
	var op core.OpId
	adopted := false
	switch e := event.(type) {
	case core.EventDurabilityChecked:
		op = e.Op
	case core.EventRuntimeStopped:
		op = e.Op
	case core.EventOwnerReleased:
		op = e.Op
	case core.EventSuccessorAdopted:
		op, adopted = e.Op, e.Result.IsOk()
	case core.EventTimerFired:
		if deadline, ok := e.Timer.(core.TimerOperationDeadline); ok {
			if step, found := a.phaseOps[deadline.Op]; found {
				delete(a.phaseOps, deadline.Op)
				delete(a.handoffs, step.cell)
			}
		}
		return
	case nil, core.EventStartNodeLease, core.EventEngineLost, core.EventRuntimeLost, core.EventSelfNodeLeaseRead,
		core.EventNodeLeaseCasCompleted, core.EventLocalCellsRead, core.EventRequest, core.EventRequestAt,
		core.EventCapacityRequestAt, core.EventHandoffRequestAt, core.EventWebSocketRequestAt, core.EventGateRequestAt,
		core.EventWorkerRequest, core.EventBeginPreserve, core.EventCancel, core.EventActivityFinished,
		core.EventOutput, core.EventOutputAt, core.EventDurableReached, core.EventOwnershipVerified,
		core.EventWebSocketOpened, core.EventWebSocketClosed, core.EventAlarmObserved, core.EventAlarmFinished,
		core.EventWakeHint, core.EventWakeHintAt, core.EventOwnerRead, core.EventNodeLogRecovered,
		core.EventNudgeNodeLease, core.EventNodeLeaseRead, core.EventCapacityPeersRead, core.EventOwnerCasCompleted,
		core.EventRestoreCompleted, core.EventRuntimeStarted, core.EventGenerationChanged, core.EventPublished,
		core.EventRuntimeStopFailed, core.EventRuntimeStopCancelled, core.EventEvict, core.EventEvictRequested,
		core.EventLoadSampled, core.EventInvalidateRemote, core.EventFleetLeasesSampled, core.EventNodeFenced,
		core.EventReleaseAll, core.EventRebalance,
		core.EventSaved:
		return
	}
	step, found := a.phaseOps[op]
	if !found {
		return
	}
	delete(a.phaseOps, op)
	timing := a.handoffs[step.cell]
	if timing == nil {
		return
	}
	elapsed := elapsedUs(step.startedMonoMs, a.monoMs())
	if step.phase != handoffAdopt {
		timing.phases[step.phase] = elapsed
		return
	}
	if adopted {
		delete(a.handoffs, step.cell)
		a.log.Info("handoff pipeline completed", "event", "cell_handoff_timing", "cell", step.cell,
			"quiesce_us", timing.quiesceUs, "durability_us", timing.phases[handoffDurability],
			"stop_us", timing.phases[handoffStop], "release_us", timing.phases[handoffRelease],
			"adopt_us", elapsed, "total_us", elapsedUs(timing.nominatedMonoMs, a.monoMs()))
	}
}
