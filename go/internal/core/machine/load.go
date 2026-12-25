package machine

import (
	"fmt"
	"slices"

	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/machine/internal/authority"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/machine/internal/cells"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/machine/internal/outputgate"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/machine/internal/placement"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/machine/internal/requests"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/pressure"
)

func Load(facts core.Facts, ownerAsked map[core.OpId]bool) (m *Machine, leftovers []string) {
	m = New(facts.Node, facts.Config)
	leave := func(folder string, words []string) {
		for _, w := range words {
			leftovers = append(leftovers, folder+": "+w)
		}
	}
	var left []string
	var marks []cells.Leftover
	m.lease, left = authority.Load(facts)
	leave("authority", left)
	m.requests, left = requests.Load(facts)
	leave("requests", left)
	m.gate, left = outputgate.Load(facts, ownerAsked)
	leave("outputgate", left)
	m.others, left = placement.Load(facts)
	leave("placement", left)
	m.cells, marks = cells.Load(facts)
	for _, mark := range marks {
		leave("cells", []string{fmt.Sprintf("%s: room %s: %s", mark.Row, mark.Room, mark.Words)})
	}

	m.time = clocks{stepMs: facts.WallMs, seenMs: facts.NowMs, monoMs: facts.NowMonoMs}
	m.nextOp, m.nextTimer = facts.NextOp, facts.NextTimer
	m.draining = facts.Draining
	m.versions = facts.Generations
	m.memory, left = loadMemory(facts.Pressure)
	leave("machine", left)
	m.activity, m.lastWorker = facts.Activity, facts.WorkerCursor
	for _, start := range facts.RetiredRuntimeOps {
		m.lateStarts.Set(start.Op, lateStart{room: start.Cell, epoch: start.Epoch})
	}
	return m, leftovers
}

func (m *Machine) Same(facts core.Facts) (different []string) {
	add := func(folder string, words []string) {
		for _, w := range words {
			different = append(different, folder+": "+w)
		}
	}
	add("machine", m.sameOwn(facts))
	add("authority", m.lease.Same(facts))
	add("cells", m.cells.Same(facts))
	add("requests", m.requests.Same(facts))
	add("outputgate", m.gate.Same(facts))
	add("placement", m.others.Same(facts))
	return different
}

func (m *Machine) sameOwn(facts core.Facts) (words []string) {
	compare := func(name string, here, today any) {
		if here != today {
			words = append(words, fmt.Sprintf("%s is %v, today %v", name, here, today))
		}
	}
	compare("the node", m.node, facts.Node)
	compare("the configuration", m.config, facts.Config)
	compare("the clocks", m.time, clocks{stepMs: facts.WallMs, seenMs: facts.NowMs, monoMs: facts.NowMonoMs})
	compare("the next operation", m.nextOp, facts.NextOp)
	compare("the next timer", m.nextTimer, facts.NextTimer)
	compare("draining", m.draining, facts.Draining)
	compare("the memory", m.memory.view(facts.Pressure), facts.Pressure)
	compare("the activity", m.activity, facts.Activity)
	compare("the last room with a job", m.lastWorker, facts.WorkerCursor)
	if !sameVersions(m.versions, facts.Generations) {
		words = append(words, fmt.Sprintf("the versions are %v, today %v", m.versions, facts.Generations))
	}
	var late []core.RetiredFacts
	for op, start := range m.lateStarts.Range() {
		late = append(late, core.RetiredFacts{Op: op, Cell: start.room, Epoch: start.epoch})
	}
	if !slices.Equal(late, facts.RetiredRuntimeOps) {
		words = append(words, fmt.Sprintf("the late starts are %v, today %v", late, facts.RetiredRuntimeOps))
	}
	return words
}

func loadMemory(facts core.PressureFacts) (loaded memory, leftovers []string) {
	loaded = memory{headroom: facts.MemoryHeadroom}
	cut, sheds := facts.Cut.Get()
	switch {
	case sheds:
		loaded.walk = option.Some(walk{over: facts.Latches, bytes: cut.Bytes, rooms: cut.Cells})
	case facts.ShedFloor != 0:
		leftovers = append(leftovers, fmt.Sprintf("the floor of a walk that is over is %d", facts.ShedFloor))
	}
	return loaded, leftovers
}

func (m memory) view(today core.PressureFacts) core.PressureFacts {
	view := core.PressureFacts{MemoryHeadroom: m.headroom, ShedFloor: today.ShedFloor}
	last, sheds := m.walk.Get()
	if !sheds {
		return view
	}
	view.Shedding, view.Latches, view.ShedFloor = true, last.over, last.down()
	view.Cut = option.Some(core.ShedCutFacts{Metric: pressure.WalkMetric(last.over), Bytes: last.bytes, Cells: last.rooms})
	view.ShedReason = m.why()
	return view
}

func sameVersions(a, b core.GenerationFacts) bool {
	sameTarget := func(a, b core.GenerationTargetFacts) bool {
		return a.App == b.App && a.Id == b.Id && a.ChangedMonoMs == b.ChangedMonoMs && a.MaxAgeMs == b.MaxAgeMs &&
			slices.Equal(a.EagerClasses, b.EagerClasses)
	}
	return a.Current == b.Current && a.ChangedMonoMs == b.ChangedMonoMs && a.MaxAgeMs == b.MaxAgeMs &&
		a.Dedicated == b.Dedicated && slices.Equal(a.EagerClasses, b.EagerClasses) &&
		slices.EqualFunc(a.Targets, b.Targets, sameTarget)
}
