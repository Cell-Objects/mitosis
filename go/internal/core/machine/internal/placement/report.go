package placement

import (
	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/ordered"
)

type report interface {
	isReport()
	sampledMs() uint64
}

type (
	open struct {
		SampledMs     uint64
		Rooms         ordered.OrderedSet[core.CellId]
		RefusedBefore option.Opt[uint64]
	}
	refused struct{ SampledMs uint64 }
)

func (open) isReport()    {}
func (refused) isReport() {}

func (r open) sampledMs() uint64    { return r.SampledMs }
func (r refused) sampledMs() uint64 { return r.SampledMs }

func (o *Others) heard(peer core.CapacityPeer) {
	if peer.SampledMs == 0 {
		return
	}
	if known, found := o.reports.Get(peer.Node); found && peer.SampledMs <= known.sampledMs() {
		return
	}
	o.replaceReport(peer.Node, open{SampledMs: peer.SampledMs})
}

func (o *Others) openTo(node core.NodeId, sampledMs uint64) (open, bool) {
	known, _ := o.reports.Get(node)
	switch known := known.(type) {
	case open:
		before, any := known.RefusedBefore.Get()
		return known, !any || sampledMs > before
	case refused:
		return open{}, false
	}
	return open{}, false
}

func (o *Others) sendTo(room core.CellId, node core.NodeId) {
	o.leavePlace(room)
	known, _ := o.reports.Get(node)
	if report, isOpen := known.(open); isOpen {
		report.Rooms.Insert(room)
		o.reports.Set(node, report)
		o.placeOf.Set(room, node)
	}
}

func (o *Others) leavePlace(room core.CellId) {
	node, _ := o.placeOf.Delete(room)
	known, _ := o.reports.Get(node)
	if report, isOpen := known.(open); isOpen {
		report.Rooms.Delete(room)
		o.reports.Set(node, report)
	}
}

func (o *Others) refuse(room core.CellId, node core.NodeId, sampledMs uint64) {
	o.leavePlace(room)
	known, _ := o.reports.Get(node)
	switch known := known.(type) {
	case open:
		if sampledMs < known.SampledMs {
			known.RefusedBefore = option.Some(max(sampledMs, known.RefusedBefore.UnwrapOr(0)))
			o.reports.Set(node, known)
			return
		}
	case refused:
		sampledMs = max(sampledMs, known.SampledMs)
	}
	o.replaceReport(node, refused{SampledMs: sampledMs})
}

func (o *Others) replaceReport(node core.NodeId, next report) {
	o.dropReport(node)
	o.reports.Set(node, next)
}

func (o *Others) dropReport(node core.NodeId) {
	known, _ := o.reports.Delete(node)
	if report, isOpen := known.(open); isOpen {
		for room := range report.Rooms.Range() {
			o.placeOf.Delete(room)
		}
	}
}

func cloneReport(of report) report {
	switch of := of.(type) {
	case open:
		of.Rooms = of.Rooms.Clone()
		return of
	case refused:
		return of
	}
	panic("placement: an unknown report")
}
