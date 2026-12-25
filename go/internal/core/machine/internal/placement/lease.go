package placement

import (
	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
	"github.com/Cell-Objects/mitosis-go/go/internal/logtier"
)

type Lease struct {
	Addr         string
	PeerProtocol uint16
	Ends         core.RemoteLeaseDeadline
}

type Route struct {
	To  core.RouteRemote
	Why core.RemoteCache
}

type Owner interface{ isOwner() }

type (
	OwnerAlive           struct{ Route Route }
	OwnerSpeaksOtherwise struct{}
	OwnerGone            struct{}
	OwnerGoneLogOpen     struct{}
	OwnerUnknown         struct{}
)

func (OwnerAlive) isOwner()           {}
func (OwnerSpeaksOtherwise) isOwner() {}
func (OwnerGone) isOwner()            {}
func (OwnerGoneLogOpen) isOwner()     {}
func (OwnerUnknown) isOwner()         {}

func (o *Others) KnownOwner(me Self, node core.NodeId, epoch core.Epoch, now Now) (owner Owner, known bool) {
	lease, found := o.leases.Get(node)
	if !found || !now.before(lease.Ends) {
		o.leases.Delete(node)
		return OwnerUnknown{}, false
	}
	return lease.owner(me, node, epoch), true
}

func (o *Others) LeaseRead(
	me Self, node core.NodeId, epoch core.Epoch, asked, now Now,
	read option.Result[option.Opt[core.NodeLeaseRecord], core.Failure],
) Owner {
	answer, ok := read.Get()
	if !ok {
		return OwnerUnknown{}
	}
	record, found := answer.Get()
	if !found {
		return OwnerGone{}
	}
	reachable := record.Node == node && record.Addr != ""
	lease := Lease{
		Addr: record.Addr, PeerProtocol: record.PeerProtocol,
		Ends: ends(record.ExpiresMs, asked.MonoMs, now.Ms),
	}
	if reachable && now.before(lease.Ends) {
		o.keepNewer(node, lease, now)
	}
	if reachable && heldAt(record.ExpiresMs, asked.Ms) {
		return lease.owner(me, node, epoch)
	}
	if logClosed(record) {
		return OwnerGone{}
	}
	return OwnerGoneLogOpen{}
}

func logClosed(record core.NodeLeaseRecord) bool {
	state, opened := record.LogState.Get()
	return opened && state == logtier.LogStateSealed
}

func (o *Others) keepNewer(node core.NodeId, lease Lease, now Now) {
	known, found := o.leases.Get(node)
	if found && now.before(known.Ends) && older(lease.Ends, known.Ends) {
		return
	}
	o.leases.Set(node, lease)
}

func (l Lease) owner(me Self, node core.NodeId, epoch core.Epoch) Owner {
	if l.PeerProtocol != me.PeerProtocol {
		return OwnerSpeaksOtherwise{}
	}
	return OwnerAlive{Route: Route{
		To:  core.RouteRemote{Node: node, Addr: l.Addr, Epoch: epoch, PeerProtocol: l.PeerProtocol},
		Why: core.RemoteCacheOwnerLease{Deadline: l.Ends},
	}}
}
