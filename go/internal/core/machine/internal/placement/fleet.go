package placement

import (
	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/arith"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/ordered"
)

const renewMaxMs = 600_000

func (o *Others) FleetSeen(peers []core.CapacityPeer, askedMonoMs, answeredMs uint64, now Now) {
	o.look = ordered.OrderedMap[core.NodeId, Lease]{}
	for _, peer := range peers {
		o.look.Set(peer.Node, Lease{
			Addr: peer.Addr, PeerProtocol: peer.PeerProtocol,
			Ends: ends(peer.ExpiresMs, askedMonoMs, max(answeredMs, now.Ms)),
		})
	}
}

type Reuse interface{ isReuse() }

type (
	ReuseIt      struct{}
	ReuseRenewed struct{}
	LookAgain    struct{}
)

func (ReuseIt) isReuse()      {}
func (ReuseRenewed) isReuse() {}
func (LookAgain) isReuse()    {}

func (o *Others) Reuse(route Route, now Now) Reuse {
	switch why := route.Why.(type) {
	case core.RemoteCacheUncached:
		return LookAgain{}
	case core.RemoteCacheCapacitySample:
		if now.before(why.Deadline) {
			return ReuseIt{}
		}
		return LookAgain{}
	case core.RemoteCacheOwnerLease:
		if now.before(why.Deadline) {
			return ReuseIt{}
		}
		if o.renewed(route.To, why.Deadline, now) {
			return ReuseRenewed{}
		}
		return LookAgain{}
	}
	panic("placement: an unknown reason for a route")
}

func (o *Others) renewed(to core.RouteRemote, ranOut core.RemoteLeaseDeadline, now Now) bool {
	_, ranOutMonoMs := ranOut.Ends()
	if now.MonoMs >= arith.SatAddU64(ranOutMonoMs, renewMaxMs) {
		return false
	}
	seen, found := o.look.Get(to.Node)
	return found && seen.Addr == to.Addr && seen.PeerProtocol == to.PeerProtocol && now.before(seen.Ends)
}
