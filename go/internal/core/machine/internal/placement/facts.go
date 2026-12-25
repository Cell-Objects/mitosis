package placement

import (
	"fmt"
	"slices"

	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/ordered"
)

func Load(facts core.Facts) (o *Others, leftovers []string) {
	o = &Others{}
	odd := func(format string, about ...any) { leftovers = append(leftovers, fmt.Sprintf(format, about...)) }
	for _, known := range facts.Placement.Leases {
		if endMs, _ := known.Deadline.Ends(); known.Record.Node != known.Node || known.Record.ExpiresMs != endMs {
			odd("the lease kept for %s is of %s until %d, and ends at %d",
				known.Node, known.Record.Node, known.Record.ExpiresMs, endMs)
		}
		o.leases.Set(known.Node, Lease{Addr: known.Record.Addr, PeerProtocol: known.Record.PeerProtocol, Ends: known.Deadline})
	}
	for _, seen := range facts.Placement.Sampled {
		o.look.Set(seen.Node, Lease{Addr: seen.Addr, PeerProtocol: seen.PeerProtocol, Ends: seen.Deadline})
	}
	refusals, counted := byNode(facts.Placement.Rejections), byNode(facts.Placement.Reservations)
	for _, sample := range facts.Placement.Samples {
		node := sample.Id
		at, was := refusals.Delete(node)
		if was && at > sample.Count {
			odd("%s refused a room under a report of %d, and reported last at %d", node, at, sample.Count)
		}
		if was && at >= sample.Count {
			o.reports.Set(node, refused{SampledMs: at})
			continue
		}
		report := open{SampledMs: sample.Count}
		if was {
			report.RefusedBefore = option.Some(at)
		}
		o.reports.Set(node, report)
		count, any := counted.Delete(node)
		if !any {
			continue
		}
		for _, room := range sentOnTheWordOf(facts.Cells, node, sample.Count) {
			if count > 0 {
				o.sendTo(room, node)
				count--
			}
		}
		if count > 0 {
			odd("%d places at %s are counted, and no room is on its way there", count, node)
		}
		for ; count > 0; count-- {
			o.sendTo(standIn(node, count), node)
		}
	}
	for node := range refusals.Range() {
		odd("%s refused a room under a report that is not known", node)
	}
	for node, count := range counted.Range() {
		odd("%d places at %s are counted, and it takes no rooms", count, node)
	}
	return o, leftovers
}

func sentOnTheWordOf(rooms []core.CellFacts, node core.NodeId, sampledMs uint64) (sent []core.CellId) {
	for _, room := range rooms {
		route, isRemote := room.Phase.(core.PhaseRemote)
		if !isRemote || route.Node != node {
			continue
		}
		if why, isGuess := route.Cache.(core.RemoteCacheCapacitySample); isGuess && why.SampledMs == sampledMs {
			sent = append(sent, room.Id)
		}
	}
	return sent
}

func standIn(node core.NodeId, number uint64) core.CellId {
	return fmt.Sprintf("\x00%d at %s", number, node)
}

func byNode(counts []core.CountFacts) (all ordered.OrderedMap[core.NodeId, uint64]) {
	for _, count := range counts {
		all.Set(count.Id, count.Count)
	}
	return all
}

func (o *Others) Same(facts core.Facts) (differences []string) {
	compare := func(what string, here, today []string) {
		for _, line := range here {
			if !slices.Contains(today, line) {
				differences = append(differences, what+", only here: "+line)
			}
		}
		for _, line := range today {
			if !slices.Contains(here, line) {
				differences = append(differences, what+", only in today's core: "+line)
			}
		}
	}

	var here, today []string
	for node, lease := range o.leases.Range() {
		here = append(here, leaseLine(node, lease))
	}
	for _, known := range facts.Placement.Leases {
		today = append(today, leaseLine(known.Node, Lease{known.Record.Addr, known.Record.PeerProtocol, known.Deadline}))
	}
	compare("a lease that was read", here, today)

	here, today = nil, nil
	for node, lease := range o.look.Range() {
		here = append(here, leaseLine(node, lease))
	}
	for _, seen := range facts.Placement.Sampled {
		today = append(today, leaseLine(seen.Node, Lease{seen.Addr, seen.PeerProtocol, seen.Deadline}))
	}
	compare("the newest look at the fleet", here, today)

	var samples, refusals, places []string
	for node, known := range o.reports.Range() {
		samples = append(samples, countLine(node, known.sampledMs()))
		switch known := known.(type) {
		case open:
			if before, any := known.RefusedBefore.Get(); any {
				refusals = append(refusals, countLine(node, before))
			}
			if known.Rooms.Len() > 0 {
				places = append(places, countLine(node, uint64(known.Rooms.Len())))
			}
		case refused:
			refusals = append(refusals, countLine(node, known.SampledMs))
		}
	}
	compare("when a node reported", samples, countLines(facts.Placement.Samples))
	compare("the report under which a node refused", refusals, countLines(facts.Placement.Rejections))
	compare("the places at a node", places, countLines(facts.Placement.Reservations))
	return differences
}

func leaseLine(node core.NodeId, lease Lease) string {
	endMs, endMonoMs := lease.Ends.Ends()
	return fmt.Sprintf("%s at %q, protocol %d, until %d or %d on the stopwatch", node, lease.Addr, lease.PeerProtocol, endMs, endMonoMs)
}

func countLine(node core.NodeId, count uint64) string { return fmt.Sprintf("%s %d", node, count) }

func countLines(counts []core.CountFacts) (lines []string) {
	for _, count := range counts {
		lines = append(lines, countLine(count.Id, count.Count))
	}
	return lines
}

func (o *Others) CheckDerived() (differences []string) {
	var again ordered.OrderedMap[core.CellId, core.NodeId]
	for node, known := range o.reports.Range() {
		switch known := known.(type) {
		case open:
			for room := range known.Rooms.Range() {
				if other, twice := again.Set(room, node); twice {
					differences = append(differences, fmt.Sprintf("room %q holds a place at %s and at %s", room, other, node))
				}
			}
		case refused:
		}
	}
	for room, node := range again.Range() {
		if listed, _ := o.placeOf.Get(room); listed != node {
			differences = append(differences, fmt.Sprintf("room %q holds a place at %s, and the list says %q", room, node, listed))
		}
	}
	for room, node := range o.placeOf.Range() {
		if !again.Has(room) {
			differences = append(differences, fmt.Sprintf("the list says that room %q holds a place at %s", room, node))
		}
	}
	return differences
}
