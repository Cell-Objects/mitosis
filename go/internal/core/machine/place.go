package machine

import (
	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/machine/internal/cells"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/machine/internal/placement"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
)

func (s *step) me() placement.Self {
	space := placement.Full
	switch {
	case s.config.MaxResident == 0:
		space = placement.HoldsNoRooms
	case s.hasPlace():
		space = placement.HasSpace
	}
	return placement.Self{Node: s.node, PeerProtocol: s.config.PeerProtocol, Space: space}
}

func (s *step) fleetNow() placement.Now {
	return placement.Now{Ms: s.time.seenMs, MonoMs: s.time.monoMs}
}

func (s *step) findPlace(id core.CellId, claim core.Claim, ownerDied bool) {
	if s.takesNoMore(id, claim.Prior) {
		return
	}
	onlyOwnership := s.requests.WaitOnlyForOwner(id)
	if !ownerDied && !onlyOwnership && !s.hasPlace() {
		for _, sent := range s.requests.RefuseSentHere(id, core.RequestErrorCapacityExhausted) {
			s.give(sent)
		}
	}
	switch taker := placement.WhoTakes(s.me(), placement.Wanted{
		OwnerDied: ownerDied, OnlyOwnership: onlyOwnership, Callers: s.requests.Waits(id), Fleet: s.config.RequireNodeLease,
	}).(type) {
	case placement.ThisNode:
		if s.uncalled(id) {
			s.settle(id)
		} else {
			s.claim(id, claim)
		}
	case placement.ThisNodeWaits:
		s.claimOrWait(id, claim, taker.PutOneOut)
	case placement.SomebodyElse:
		op := s.Op()
		s.must(s.cells.ReadCapacity(id, op, claim, s.time.monoMs), "to look for a node with space")
		s.give(core.EffectReadCapacityPeers{Op: op, Cell: id})
	case placement.NobodyCan:
		s.giveUp(id, core.RequestErrorCapacityExhausted)
	}
}

func (s *step) loadsAnswered(op core.OpId, takenMs uint64, peers option.Result[[]core.CapacityPeer, core.Failure]) {
	id, room, _ := s.cells.WaitsFor(op)
	reading, waits := room.Phase.(cells.ReadingCapacity)
	if !waits || reading.Op != op {
		return
	}
	loads := placement.Loads{Room: id, AskedMonoMs: reading.IssuedMonoMs, TakenMs: takenMs, Peers: peers}
	switch choice := s.others.Choose(s.me(), loads, s.fleetNow()).(type) {
	case placement.SendTo:
		s.sendRoom(id, choice.Route)
	case placement.ThisNode:
		s.claimOrWait(id, reading.Claim, true)
	case placement.ThisNodeWaits:
		s.claimOrWait(id, reading.Claim, choice.PutOneOut)
	case placement.SomebodyElse, placement.NobodyCan:
		s.giveUp(id, core.RequestErrorCapacityExhausted)
	}
}

func (s *step) sendRoom(id core.CellId, route placement.Route) {
	s.must(s.cells.Route(id, cells.Remote{
		Node: route.To.Node, Addr: route.To.Addr, Epoch: route.To.Epoch, PeerProtocol: route.To.PeerProtocol, Cache: route.Why,
	}), "to note where the room is")
	if s.hasSleepingSockets(id) {
		s.closeAsleep(id)
	}
	s.sendAll(id, route.To)
}

func routeOf(remote cells.Remote) placement.Route {
	return placement.Route{
		To: core.RouteRemote{
			Node: remote.Node, Addr: remote.Addr, Epoch: remote.Epoch, PeerProtocol: remote.PeerProtocol,
		},
		Why: remote.Cache,
	}
}

func (s *step) callFailed(id core.CellId, node core.NodeId, epoch core.Epoch) {
	why := option.None[core.RemoteCache]()
	if route, failed := s.cells.RouteFailed(id, node, epoch); failed {
		why = option.Some(route.Cache)
	}
	s.others.CallFailed(id, node, why)
}
