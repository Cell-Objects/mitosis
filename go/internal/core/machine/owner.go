package machine

import (
	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/arith"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/machine/internal/cells"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/machine/internal/placement"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
)

func (s *step) askOwner(id core.CellId) {
	op := s.Op()
	s.must(s.cells.ReadOwner(id, op), "to ask who owns the room")
	s.give(core.EffectReadOwner{Op: op, Cell: id})
}

type ownerRead = option.Result[option.Opt[core.OwnerRecord], core.Failure]

func (s *step) ownerAnswered(op core.OpId, nowMs uint64, read ownerRead) {
	id, room, _ := s.cells.WaitsFor(op)
	if reading, waits := room.Phase.(cells.ReadingOwner); waits && reading.Op == op {
		if reading.Confirm && s.uncalled(id) {
			s.confirmed(op, id, read)
			return
		}
		s.routeByOwner(id, nowMs, read, 0)
		return
	}
	unclear, waits := room.Phase.(cells.ReconcilingAcquire)
	if !waits || unclear.Op != op {
		return
	}
	if s.names(read, unclear.Claim.Epoch) {
		s.claimLanded(op, id, unclear.Claim, true)
	} else {
		s.routeByOwner(id, nowMs, read, unclear.Claim.Reconciles)
	}
	s.placeNext()
}

func (s *step) names(read ownerRead, epoch core.Epoch) bool {
	answer, _ := read.Get()
	record, _ := answer.Get()
	return record.Node == option.Some(s.node) && record.Epoch == epoch
}

func (s *step) confirmed(op core.OpId, id core.CellId, read ownerRead) {
	answer, _ := read.Get()
	record, _ := answer.Get()
	if record.Node == option.Some(s.node) {
		s.must(s.cells.ConfirmedHere(op, record.Epoch), "to confirm the room")
		return
	}
	s.settle(id)
}

func (s *step) routeByOwner(id core.CellId, nowMs uint64, read ownerRead, unclear uint32) {
	answer, ok := read.Get()
	if !ok {
		if room, _ := s.cells.Room(id); room.ClaimIsUnclear() {
			s.must(s.cells.ClaimLost(id), "to remember a claim that may have landed")
			s.refuseAll(id, core.RequestErrorResolveFailed)
			return
		}
		s.giveUp(id, core.RequestErrorResolveFailed)
		return
	}
	record, exists := answer.Get()
	s.must(s.cells.RecordNames(id, record.Node), "to note whom the record names")
	if !exists {
		s.findPlace(id, core.Claim{Guard: core.CasGuardAbsent{}, Epoch: 1, Reconciles: unclear}, false)
		return
	}
	owner, owned := record.Node.Get()
	if owned && owner != s.node {
		s.askWhetherAlive(id, nowMs, owner, record)
		return
	}
	claim, ok := s.nextClaim(id, record, !owned)
	if !ok {
		return
	}
	claim.Reconciles = unclear
	if owned {
		s.claimOrWait(id, claim, true)
	} else {
		s.findPlace(id, claim, false)
	}
}

func (s *step) nextClaim(id core.CellId, record core.OwnerRecord, takeover bool) (core.Claim, bool) {
	epoch, ok := arith.CheckedAddU64(record.Epoch, 1)
	if !ok {
		s.giveUp(id, core.RequestErrorResolveFailed)
	}
	return core.Claim{
		Guard: core.CasGuardMatch{Etag: record.Etag}, Epoch: epoch, Takeover: takeover, Prior: record.Node,
	}, ok
}

func (s *step) askWhetherAlive(id core.CellId, nowMs uint64, owner core.NodeId, record core.OwnerRecord) {
	if judged, known := s.others.KnownOwner(s.me(), owner, record.Epoch, s.fleetNow()); known {
		s.ownerJudged(id, record, judged)
		return
	}
	op := s.Op()
	s.must(s.cells.ReadLease(id, op, record, nowMs, s.time.monoMs), "to ask whether the owner is alive")
	s.give(core.EffectReadNodeLease{Op: op, Cell: id, Owner: owner})
}

func (s *step) leaseAnswered(op core.OpId, read option.Result[option.Opt[core.NodeLeaseRecord], core.Failure]) {
	id, room, _ := s.cells.WaitsFor(op)
	reading, waits := room.Phase.(cells.ReadingNodeLease)
	if !waits || reading.Op != op {
		return
	}
	owner, _ := reading.Owner.Node.Get()
	asked := placement.Now{Ms: reading.IssuedMs, MonoMs: reading.IssuedMonoMs}
	s.ownerJudged(id, reading.Owner, s.others.LeaseRead(s.me(), owner, reading.Owner.Epoch, asked, s.fleetNow(), read))
}

func (s *step) ownerJudged(id core.CellId, record core.OwnerRecord, owner placement.Owner) {
	switch owner := owner.(type) {
	case placement.OwnerAlive:
		s.sendRoom(id, owner.Route)
	case placement.OwnerSpeaksOtherwise:
		s.giveUp(id, core.RequestErrorPeerIncompatible)
	case placement.OwnerUnknown:
		s.giveUp(id, core.RequestErrorResolveFailed)
	case placement.OwnerGone:
		if claim, ok := s.nextClaim(id, record, true); ok {
			s.findPlace(id, claim, true)
		}
	case placement.OwnerGoneLogOpen:
		if s.takesNoMore(id, record.Node) {
			return
		}
		op, dead := s.Op(), record.Node.UnwrapOr("")
		s.must(s.cells.RecoverLog(id, op, record), "to recover the log of the owner")
		s.give(core.EffectRecoverNodeLog{Op: op, Cell: id, Owner: dead})
	}
}

func (s *step) logAnswered(op core.OpId, result option.Result[option.Unit, core.Failure]) {
	id, room, _ := s.cells.WaitsFor(op)
	recovering, waits := room.Phase.(cells.RecoveringOwnerLog)
	if !waits || recovering.Op != op {
		return
	}
	switch tries := room.Recoveries(); {
	case result.IsOk():
		if claim, ok := s.nextClaim(id, recovering.Owner, true); ok {
			s.findPlace(id, claim, true)
		}
	case uint64(tries)+1 >= uint64(s.config.OwnerLogRecoveryAttempts):
		s.giveUp(id, core.RequestErrorResolveFailed)
	default:
		timer := s.Timer()
		s.must(s.cells.RecoveryFailed(op, timer), "to try the log again later")
		s.setTimer(core.TimerOwnerLogRecoveryRetry{Cell: id, Generation: timer}, s.config.OwnerLogRecoveryBackoffMs)
	}
}

func (s *step) tryLogAgain(id core.CellId, timer uint64) {
	room, _ := s.cells.Room(id)
	if waiting, waits := room.Phase.(cells.WaitingOwnerLogRecovery); !waits || waiting.Timer != timer {
		return
	}
	if s.unwanted(id) {
		s.settle(id)
		return
	}
	s.setOut(id)
}

func (s *step) giveUp(id core.CellId, why core.RequestError) {
	s.settle(id)
	s.refuseAll(id, why)
}
