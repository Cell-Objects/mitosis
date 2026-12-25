package machine

import (
	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/machine/internal/authority"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/machine/internal/cells"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/machine/internal/outputgate"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
)

func (s *step) timerFired(event core.EventTimerFired) {
	at := authority.Clocks{WallMs: event.NowMs, MonoMs: event.NowMonoMs}
	switch timer := event.Timer.(type) {
	case core.TimerNodeLeaseRenew:
		s.followLease(s.lease.RenewTimerFired(timer.Generation, at, s.now(), s))
	case core.TimerNodeLeaseFence:
		s.followLease(s.lease.FenceTimerFired(timer.Generation, at))
	case core.TimerQueuedActivation:
		s.waitedTooLong(timer.Cell, timer.Generation)
		s.startNext()
		s.placeNext()
	case core.TimerOwnerLogRecoveryRetry:
		s.tryLogAgain(timer.Cell, timer.Generation)
	case core.TimerOperationDeadline:
		s.tookTooLong(timer.Op, event.NowMs)
	case core.TimerCellAlarm:
		s.alarmDue(timer.Cell, timer.Generation, moment{event.NowMs, event.NowMonoMs})
	}
}

func (s *step) tookTooLong(op core.OpId, nowMs uint64) {
	if s.gate.Awaits(op) != outputgate.Nothing {
		s.followGate(s.gate.Expired(op))
		return
	}
	id, room, waits := s.cells.WaitsFor(op)
	if !waits {
		return
	}
	if room.ReleaseOp() == option.Some(op) {
		s.releaseAnswered(op, option.Err[core.CasOutcome](core.FailureDefinite))
		return
	}
	if alarm, runs := room.Alarm.(cells.Firing); runs && alarm.Op == op {
		s.setDeadlineAgain(op)
		return
	}
	switch room.Phase.(type) {
	case cells.ReadingOwner, cells.ReconcilingAcquire:
		s.ownerAnswered(op, nowMs, option.Err[option.Opt[core.OwnerRecord]](core.FailureDefinite))
	case cells.ReadingNodeLease:
		s.leaseAnswered(op, option.Err[option.Opt[core.NodeLeaseRecord]](core.FailureDefinite))
	case cells.RecoveringOwnerLog:
		s.logAnswered(op, option.Err[option.Unit](core.FailureAmbiguous))
	case cells.ReadingCapacity:
		s.loadsAnswered(op, nowMs, option.Err[[]core.CapacityPeer](core.FailureDefinite))
	case cells.Acquiring:
		s.claimAnswered(op, option.Err[core.CasOutcome](core.FailureAmbiguous))
	case cells.Starting:
		s.startTookTooLong(op, id)
	case cells.Publishing:
		s.publishAnswered(op, option.Err[option.Unit](core.FailureAmbiguous))
	case cells.EnsuringDurability:
		s.savesChecked(op, false, core.EvictFailureDurabilityTimeout)
	case cells.Adopting:
		s.adoptionAnswered(op, option.Err[core.AdoptedCell](core.FailureDefinite))
	case cells.Inactive, cells.WaitingActivation, cells.WaitingOwnerLogRecovery, cells.WaitingCapacity, cells.Restoring,
		cells.Resident, cells.Quiescing, cells.Swapping, cells.Cleaning, cells.Dormant, cells.HandingOff, cells.Remote,
		cells.Fenced:
	}
}

func (s *step) setDeadlineAgain(op core.OpId) {
	if limit, some := s.config.OperationDeadlineMs.Get(); some {
		s.setTimer(core.TimerOperationDeadline{Op: op}, limit)
	}
}
