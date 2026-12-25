package machine

import (
	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/machine/internal/authority"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/machine/internal/cells"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/machine/internal/outputgate"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/machine/internal/placement"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/machine/internal/requests"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/ordered"
)

type Machine struct {
	node   core.NodeId
	config core.Config

	lease    *authority.Lease
	cells    *cells.Table
	requests *requests.Table
	gate     *outputgate.Gate
	others   *placement.Others

	time       clocks
	nextOp     core.OpId
	nextTimer  uint64
	draining   bool
	versions   core.GenerationFacts
	memory     memory
	activity   core.ActivitySnapshot
	lastWorker option.Opt[core.CellId]
	lateStarts ordered.OrderedMap[core.OpId, lateStart]
}

type clocks struct {
	stepMs uint64
	seenMs uint64
	monoMs uint64
}

type lateStart struct {
	room  core.CellId
	epoch core.Epoch
}

func New(node core.NodeId, config core.Config) *Machine {
	return &Machine{
		node: node, config: config,
		lease: authority.New(node), cells: cells.New(node), requests: requests.New(), gate: outputgate.New(),
		others: &placement.Others{},
		nextOp: 1, nextTimer: 1,
	}
}

func (m *Machine) Clone() *Machine {
	copied := *m
	copied.lease, copied.cells, copied.requests = m.lease.Clone(), m.cells.Clone(), m.requests.Clone()
	copied.gate, copied.others = m.gate.Clone(), m.others.Clone()
	copied.lateStarts = m.lateStarts.Clone(nil)
	return &copied
}

func (m *Machine) CheckDerived() (wrong []string) {
	add := func(folder string, words ...string) {
		for _, w := range words {
			wrong = append(wrong, folder+": "+w)
		}
	}
	add("cells", m.cells.CheckDerived()...)
	add("outputgate", m.gate.CheckDerived()...)
	add("placement", m.others.CheckDerived()...)
	if err := m.requests.CheckDerived(); err != nil {
		add("requests", err.Error())
	}
	if err := m.lease.CheckDerived(); err != nil {
		add("authority", err.Error())
	}
	if err := m.requests.CheckHeldBack(m.gate.Holds); err != nil {
		add("requests and outputgate", err.Error())
	}
	return wrong
}

func (m *Machine) UnderWay() (what []string) {
	for _, each := range []struct {
		name  string
		count int
	}{
		{"requests", m.requests.Len()},
		{"rooms that queue for a start", len(m.cells.QueuedForStart())},
		{"rooms that queue for a place", len(m.cells.QueuedForPlace())},
		{"rooms that start", int(m.cells.ColdStarts())},
		{"rooms that leave", int(m.cells.Moving())},
		{"rooms that change to a new version", int(m.cells.Renewing())},
		{"rooms that resume or are confirmed", len(m.cells.Resuming()) + len(m.cells.Confirming())},
		{"proofs", len(m.gate.Asked())},
	} {
		if each.count > 0 {
			what = append(what, each.name)
		}
	}
	return what
}
