package node

import (
	"maps"
	"slices"
	"sync"

	"github.com/Cell-Objects/mitosis-go/go/internal/actor"
	"github.com/Cell-Objects/mitosis-go/go/internal/engine/wire"
)

type surface struct {
	mu       sync.Mutex
	draining map[uint64]drainingGeneration
	held     map[uint64]*generation
}

type drainingGeneration struct {
	version string
	script  string
}

func newSurface() *surface {
	return &surface{draining: map[uint64]drainingGeneration{}, held: map[uint64]*generation{}}
}

func (s *surface) hold(g *generation) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.held[g.id] = g
}

func (s *surface) drop(id uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.held, id)
}

func (s *surface) generation(id uint64) *generation {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.held[id]
}

func (s *surface) running() []*generation {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Collect(maps.Values(s.held))
}

func (s *surface) oldest() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.held) == 0 {
		return 0
	}
	return slices.Min(slices.Collect(maps.Keys(s.held)))
}

func (s *surface) replaced(old uint64, version, script string, sameEngine bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !sameEngine {
		clear(s.draining)
		clear(s.held)
		return
	}
	s.draining[old] = drainingGeneration{version: version, script: script}
}

func (s *surface) drained(generation uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.draining, generation)
	delete(s.held, generation)
}

func (s *surface) resumed(generation uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.draining, generation)
}

func (s *surface) drainingView(pools []*wire.PoolCensus) []map[string]any {
	s.mu.Lock()
	defer s.mu.Unlock()
	view := []map[string]any{}
	for _, id := range slices.Sorted(maps.Keys(s.draining)) {
		g := s.draining[id]
		view = append(view, map[string]any{"generation": id, "version": g.version, "isolates": isolateCensus(pools, id, g.script)})
	}
	return view
}

type poolCensus struct {
	Live          uint64 `json:"live"`
	LiveEmpty     uint64 `json:"live_empty"`
	Retiring      uint64 `json:"retiring"`
	Freed         uint64 `json:"freed"`
	Cells         uint64 `json:"cells"`
	Requests      uint64 `json:"requests"`
	Turns         uint64 `json:"turns"`
	HeapBytes     uint64 `json:"heap_bytes"`
	ExternalBytes uint64 `json:"external_bytes"`
}

func poolOf(p *wire.PoolCensus) poolCensus {
	return poolCensus{
		Live: p.GetLive(), LiveEmpty: p.GetLiveEmpty(), Retiring: p.GetRetiring(), Freed: p.GetFreed(), Cells: p.GetCells(),
		Requests: p.GetRequests(), Turns: p.GetTurns(), HeapBytes: p.GetHeapBytes(), ExternalBytes: p.GetExternalBytes(),
	}
}

func isolateCensus(pools []*wire.PoolCensus, generation uint64, primary string) any {
	if pools == nil {
		return nil
	}
	census := struct {
		Stateless poolCensus            `json:"stateless"`
		Services  map[string]poolCensus `json:"services"`
		Cells     map[string]poolCensus `json:"cells"`
	}{Services: map[string]poolCensus{}, Cells: map[string]poolCensus{}}
	for _, p := range pools {
		if p.GetGeneration() != generation {
			continue
		}
		switch {
		case p.GetCellPool():
			census.Cells[p.GetScript()] = poolOf(p)
		default:
			census.Services[p.GetScript()] = poolOf(p)
			if p.GetScript() == primary {
				census.Stateless = poolOf(p)
			}
		}
	}
	return census
}

func (n *Node) stateFields(state map[string]any, snapshot actor.Snapshot, actorErr error) {
	if actorErr == nil && len(snapshot.Pins) > 0 {
		state["drainPins"] = n.cells.handle.DrainPins().View(snapshot.Pins)
	}
	state["node_load"] = n.cells.fleet.live.Record(n.cells.env.WallMs())
	state["allocator"] = readAllocator()
	state["engine_memory"] = n.cells.sampler.engineReports()
	state["libc_malloc"] = nil
}
