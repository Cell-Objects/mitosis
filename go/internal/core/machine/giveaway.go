package machine

import (
	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/arith"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/machine/internal/cells"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
)

func (s *step) moveSome(atMost uint) {
	if s.draining || s.shedding() || !s.mayAct() {
		return
	}
	free := arith.SatSubUint(s.config.MaxReleases, s.cells.Moving())
	for _, id := range s.cells.ToMove(min(atMost, free), func(id core.CellId, room cells.Room) bool {
		return s.requests.Waits(id) || s.alarmIsNear(room) || room.Asleep.Len() > 0
	}) {
		op := s.Op()
		epoch, ok := s.cells.HandOff(id, op)
		s.must(ok, "to move the room")
		s.give(core.EffectReleaseOwner{Op: op, Cell: id, Epoch: epoch})
	}
}

func (s *step) releaseAnswered(op core.OpId, result option.Result[core.CasOutcome, core.Failure]) {
	id, room, _ := s.cells.WaitsFor(op)
	if room.ReleaseOp() != option.Some(op) {
		return
	}
	if room.ReleaseIsOld {
		s.must(s.cells.NotReleased(op), "to forget a release that a claim has overtaken")
		return
	}
	_, asleep := room.Phase.(cells.Dormant)
	_, moves := room.Phase.(cells.HandingOff)
	outcome, known := result.Get()
	toNextNode := s.draining || moves
	switch gone := known && (outcome == core.CasOutcomeApplied || toNextNode); {
	case gone && toNextNode && (asleep || moves):
		s.askToAdopt(op, id, moves)
		return
	case gone:
		s.must(s.cells.Released(op), "to forget a room that was given up")
	default:
		s.must(s.cells.NotReleased(op), "to keep a room that was not given up")
	}
	if moves && s.requests.Waits(id) {
		s.setOut(id)
	}
}

func (s *step) askToAdopt(released core.OpId, id core.CellId, moves bool) {
	op := s.Op()
	epoch, ok := s.cells.ReleasedToAdopt(released, op)
	s.must(ok, "to give the room to its next node")
	s.give(core.EffectAdoptReleased{Op: op, Cell: id, ReleasedEpoch: epoch, Rebalance: moves})
}

func (s *step) adoptionAnswered(op core.OpId, result option.Result[core.AdoptedCell, core.Failure]) {
	id, room, _ := s.cells.WaitsFor(op)
	adopting, waits := room.Phase.(cells.Adopting)
	if !waits || adopting.Op != op {
		return
	}
	if by, ok := result.Get(); ok && s.takesOver(by, adopting.ReleasedEpoch) {
		s.countMove(&s.activity.HandedOff, &s.activity.Rebalanced, adopting.Rebalance)
		s.must(s.cells.Adopted(op, cells.Remote{
			Node: by.Node, Addr: by.Addr, Epoch: by.Epoch, PeerProtocol: by.PeerProtocol, Cache: core.RemoteCacheUncached{},
		}), "to note the next node of the room")
		s.sendAll(id, core.RouteRemote{Node: by.Node, Addr: by.Addr, Epoch: by.Epoch, PeerProtocol: by.PeerProtocol})
		return
	}
	s.countMove(&s.activity.HandoffFailed, &s.activity.RebalanceFailed, adopting.Rebalance)
	s.must(s.cells.NotAdopted(op), "to note that nobody took the room")
	switch {
	case !s.requests.Waits(id):
	case adopting.Rebalance:
		s.setOut(id)
	default:
		s.refuseAll(id, core.RequestErrorNodeUnavailable)
	}
}

func (s *step) takesOver(by core.AdoptedCell, released core.Epoch) bool {
	return by.Node != s.node && by.Addr != "" && by.Epoch > released && by.PeerProtocol == s.config.PeerProtocol
}

func (s *step) countMove(all, forBalance *uint64, balances bool) {
	*all = arith.SatAddU64(*all, 1)
	if balances {
		*forBalance = arith.SatAddU64(*forBalance, 1)
	}
}
