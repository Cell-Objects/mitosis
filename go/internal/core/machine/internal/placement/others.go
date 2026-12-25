package placement

import (
	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/ordered"
)

type Others struct {
	leases  ordered.OrderedMap[core.NodeId, Lease]
	look    ordered.OrderedMap[core.NodeId, Lease]
	reports ordered.OrderedMap[core.NodeId, report]

	placeOf ordered.OrderedMap[core.CellId, core.NodeId]
}

type Self struct {
	Node         core.NodeId
	PeerProtocol uint16
	Space        Space
}

func (o *Others) Forget(node core.NodeId) {
	o.leases.Delete(node)
	o.look.Delete(node)
	o.dropReport(node)
}

func (o *Others) Clone() *Others {
	return &Others{
		leases:  o.leases.Clone(nil),
		look:    o.look.Clone(nil),
		reports: o.reports.Clone(cloneReport),
		placeOf: o.placeOf.Clone(nil),
	}
}

func (o *Others) PlaceOf(room core.CellId) (core.NodeId, bool) { return o.placeOf.Get(room) }
