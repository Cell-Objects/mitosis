package machine

import (
	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/arith"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/machine/internal/cells"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
)

func (s *step) takesNoMore(id core.CellId, prior option.Opt[core.NodeId]) bool {
	if !s.draining || prior == option.Some(s.node) {
		return false
	}
	s.giveUp(id, core.RequestErrorNodeUnavailable)
	return true
}

func (s *step) claimOrWait(id core.CellId, claim core.Claim, makeRoom bool) {
	switch {
	case s.takesNoMore(id, claim.Prior):
	case s.uncalled(id):
		s.settle(id)
	case s.hasPlace():
		s.claim(id, claim)
	case s.config.MaxResident == 0:
		s.giveUp(id, core.RequestErrorCapacityExhausted)
	default:
		s.must(s.cells.WaitToClaim(id, claim, s.watch(id)), "to queue the room for a place")
		if makeRoom {
			s.makeRoom()
		}
	}
}

func (s *step) claim(id core.CellId, claim core.Claim) {
	op := s.Op()
	s.must(s.cells.Claim(id, op, claim, s.requests.WaitOnlyForOwner(id)), "to claim the room")
	s.give(core.EffectCasOwner{Op: op, Cell: id, Guard: claim.Guard, Epoch: claim.Epoch, Takeover: claim.Takeover})
}

func (s *step) claimAnswered(op core.OpId, result option.Result[core.CasOutcome, core.Failure]) {
	id, room, _ := s.cells.WaitsFor(op)
	acquiring, waits := room.Phase.(cells.Acquiring)
	if !waits || acquiring.Op != op {
		return
	}
	outcome, known := result.Get()
	switch {
	case known && outcome == core.CasOutcomeApplied:
		s.claimLanded(op, id, acquiring.Claim, acquiring.Dormant)
	case known:
		s.askOwner(id)
	case result.Err == core.FailureAmbiguous && acquiring.Claim.Reconciles < core.MaxAcquireReconciles:
		reread := s.Op()
		s.must(s.cells.ClaimUnclear(op, reread), "to read the record again")
		s.give(core.EffectReadOwner{Op: reread, Cell: id})
	case result.Err == core.FailureAmbiguous:
		s.must(s.cells.ClaimLost(id), "to remember a claim that may have landed")
		s.refuseAll(id, core.RequestErrorAcquireFailed)
	default:
		s.giveUp(id, core.RequestErrorAcquireFailed)
	}
	s.placeNext()
}

func (s *step) claimLanded(op core.OpId, id core.CellId, claim core.Claim, placeless bool) {
	s.activity.Acquired = arith.SatAddU64(s.activity.Acquired, 1)
	if claim.Takeover {
		s.activity.ExpiredOwnerLeases = arith.SatAddU64(s.activity.ExpiredOwnerLeases, 1)
	}
	if claim.Epoch > 1 {
		s.activity.AdvancedEpochs = arith.SatAddU64(s.activity.AdvancedEpochs, 1)
	}
	switch {
	case s.requests.WaitOnlyForOwner(id), placeless && s.uncalled(id):
		_, ok := s.cells.ClaimLandedAsleep(op)
		s.must(ok, "to keep the room asleep")
	case placeless:
		s.restoreOrWait(id)
	default:
		s.restore(id)
	}
}

func (s *step) restoreOrWait(id core.CellId) {
	if s.hasPlace() {
		s.restore(id)
		return
	}
	_, ok := s.cells.WaitToRestore(id, s.watch(id))
	s.must(ok, "to queue the room for a place")
	s.makeRoom()
}

func (s *step) restore(id core.CellId) {
	op := s.Op()
	spec, ok := s.cells.Restore(id, op)
	s.must(ok, "to restore the room")
	s.give(core.EffectRestore{Op: op, Cell: id, Spec: spec})
}

func (s *step) restoreAnswered(op core.OpId, result option.Result[core.RestoreOutcome, core.Failure]) {
	id, room, _ := s.cells.WaitsFor(op)
	restoring, waits := room.Phase.(cells.Restoring)
	if !waits || restoring.Op != op {
		return
	}
	if outcome, ok := result.Get(); ok {
		if outcome.Restored {
			s.activity.Restored = arith.SatAddU64(s.activity.Restored, 1)
		}
		if alarm, some := outcome.Alarm.Get(); some && alarm.AtMs >= 0 {
			s.arm(id, alarm.AtMs, alarm.Covered, 0)
		}
		start := s.Op()
		s.must(s.cells.Restored(op, start), "to start the program")
		s.give(core.EffectStartRuntime{Op: start, Cell: id, Epoch: restoring.Spec.Epoch})
	} else {
		s.must(s.cells.RestoreFailed(op), "to let the room sleep")
		s.refuseAll(id, core.RequestErrorRestoreFailed)
	}
	s.placeNext()
}

func (s *step) startAnswered(event core.EventRuntimeStarted) {
	id, room, _ := s.cells.WaitsFor(event.Op)
	starting, waits := room.Phase.(cells.Starting)
	if !waits || starting.Op != event.Op {
		s.startedTooLate(event.Op, event.Result)
		return
	}
	if event.Result.IsOk() {
		publish := s.Op()
		s.must(s.cells.Started(event.Op, publish, event.Isolate, event.Generation), "to publish the room")
		s.give(core.EffectPublish{Op: publish, Cell: id, Epoch: starting.Epoch})
	} else {
		s.putAlarmOff(id, room)
		s.must(s.cells.StartFailed(event.Op), "to let the room sleep")
		s.refuseAll(id, core.RequestErrorRuntimeFailed)
	}
	s.placeNext()
}

func (s *step) startTookTooLong(op core.OpId, id core.CellId) {
	s.must(s.cells.StartTimedOut(op), "to note that the start takes too long")
	s.refuseAll(id, core.RequestErrorRuntimeFailed)
}

func (s *step) publishAnswered(op core.OpId, result option.Result[option.Unit, core.Failure]) {
	id, room, _ := s.cells.WaitsFor(op)
	publishing, waits := room.Phase.(cells.Publishing)
	if !waits || publishing.Op != op {
		s.startedTooLate(op, result)
		return
	}
	if result.IsOk() {
		s.must(s.cells.Published(op), "to open the room")
		s.letAllIn(id)
		return
	}
	s.putAlarmOff(id, room)
	stop := s.Op()
	s.must(s.cells.PublishFailed(op, stop), "to stop a program that nobody can reach")
	s.give(core.EffectStopRuntime{Op: stop, Cell: id, Epoch: publishing.Run.Epoch, Cause: core.StopCauseCleanup{}})
}

const failedStartWaitMs = 60_000

func (s *step) putAlarmOff(id core.CellId, room cells.Room) {
	s.cells.Uncall(id)
	switch alarm := room.Alarm.(type) {
	case cells.Armed:
		s.arm(id, alarm.AtMs, alarm.Covered, failedStartWaitMs)
	case cells.NoAlarm, cells.Firing:
	}
}
