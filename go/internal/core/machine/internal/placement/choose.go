package placement

import (
	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/arith"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
)

type Space uint8

const (
	Full Space = iota
	HasSpace
	HoldsNoRooms
)

type Taker interface{ isTaker() }

type Choice interface{ isChoice() }

type (
	ThisNode      struct{}
	ThisNodeWaits struct{ PutOneOut bool }
	SendTo        struct{ Route Route }
	SomebodyElse  struct{}
	NobodyCan     struct{}
)

func (ThisNode) isTaker()      {}
func (ThisNodeWaits) isTaker() {}
func (SomebodyElse) isTaker()  {}
func (NobodyCan) isTaker()     {}

func (ThisNode) isChoice()      {}
func (ThisNodeWaits) isChoice() {}
func (SendTo) isChoice()        {}
func (SomebodyElse) isChoice()  {}
func (NobodyCan) isChoice()     {}

type Wanted struct {
	OwnerDied     bool
	OnlyOwnership bool
	Callers       bool
	Fleet         bool
}

func WhoTakes(me Self, room Wanted) Taker {
	switch me.Space {
	case HasSpace:
		return ThisNode{}
	case Full:
		switch {
		case room.OwnerDied:
			return ThisNodeWaits{PutOneOut: true}
		case room.OnlyOwnership:
			return ThisNode{}
		case room.Callers && room.Fleet:
			return SomebodyElse{}
		}
		return ThisNodeWaits{PutOneOut: true}
	case HoldsNoRooms:
		if room.Callers && room.Fleet && !room.OnlyOwnership {
			return SomebodyElse{}
		}
		return NobodyCan{}
	}
	panic("placement: an unknown space")
}

type Loads struct {
	Room        core.CellId
	AskedMonoMs uint64
	TakenMs     uint64
	Peers       option.Result[[]core.CapacityPeer, core.Failure]
}

func (o *Others) Choose(me Self, loads Loads, now Now) Choice {
	peers, ok := loads.Peers.Get()
	if !ok {
		o.leavePlace(loads.Room)
		return hereUnasked(me.Space)
	}
	for _, peer := range peers {
		o.heard(peer)
	}
	best, found := o.best(me, peers, loads.TakenMs)
	if !found {
		o.leavePlace(loads.Room)
		return hereAlone(me.Space)
	}
	o.sendTo(loads.Room, best.Node)
	return SendTo{Route: Route{
		To: core.RouteRemote{Node: best.Node, Addr: best.Addr, Epoch: 0, PeerProtocol: best.PeerProtocol},
		Why: core.RemoteCacheCapacitySample{
			SampledMs: best.SampledMs,
			Deadline:  ends(best.ExpiresMs, loads.AskedMonoMs, max(loads.TakenMs, now.Ms)),
		},
	}}
}

func hereAlone(space Space) Choice {
	switch space {
	case HasSpace:
		return ThisNode{}
	case Full:
		return ThisNodeWaits{PutOneOut: true}
	case HoldsNoRooms:
		return NobodyCan{}
	}
	panic("placement: an unknown space")
}

func hereUnasked(space Space) Choice {
	switch space {
	case HasSpace:
		return ThisNode{}
	case Full:
		return ThisNodeWaits{PutOneOut: false}
	case HoldsNoRooms:
		return SomebodyElse{}
	}
	panic("placement: an unknown space")
}

func (o *Others) best(me Self, peers []core.CapacityPeer, takenMs uint64) (best core.CapacityPeer, found bool) {
	var fewest uint
	for _, peer := range peers {
		report, isOpen := o.openTo(peer.Node, peer.SampledMs)
		if !isOpen || !fit(me, peer, takenMs) {
			continue
		}
		rooms := arith.SatAddUint(peer.ResidentCells, uint(report.Rooms.Len()))
		if !found || lessLoaded(peer, rooms, best, fewest) {
			best, fewest, found = peer, rooms, true
		}
	}
	return best, found
}

func fit(me Self, peer core.CapacityPeer, takenMs uint64) bool {
	return peer.Node != me.Node &&
		heldAt(peer.ExpiresMs, takenMs) &&
		peer.Addr != "" &&
		peer.PeerProtocol == me.PeerProtocol &&
		peer.SampledMs != 0 &&
		!peer.Pressured
}

func lessLoaded(a core.CapacityPeer, aRooms uint, b core.CapacityPeer, bRooms uint) bool {
	if aRooms != bRooms {
		return aRooms < bRooms
	}
	if a.HostWebsockets != b.HostWebsockets {
		return a.HostWebsockets < b.HostWebsockets
	}
	if a, b := memory(a), memory(b); a != b {
		return a < b
	}
	return a.Node < b.Node
}

func memory(peer core.CapacityPeer) uint64 { return peer.InUseBytes.UnwrapOr(peer.RssBytes) }

func (o *Others) CallFailed(room core.CellId, node core.NodeId, why option.Opt[core.RemoteCache]) {
	o.leases.Delete(node)
	o.look.Delete(node)
	rested, _ := why.Get()
	if guess, ok := rested.(core.RemoteCacheCapacitySample); ok {
		o.refuse(room, node, guess.SampledMs)
	}
}
