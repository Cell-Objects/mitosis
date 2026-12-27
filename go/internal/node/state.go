package node

import (
	"context"
	"encoding/json"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/actor"
	"github.com/Cell-Objects/mitosis-go/go/internal/engine/wire"
	"github.com/Cell-Objects/mitosis-go/go/internal/enginehost"
)

type surface struct {
	mu       sync.Mutex
	draining map[uint64]*generation
	held     map[uint64]*generation
}

func newSurface() *surface {
	return &surface{draining: map[uint64]*generation{}, held: map[uint64]*generation{}}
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

func (s *surface) replaced(old *generation, sameEngine bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !sameEngine {
		clear(s.draining)
		clear(s.held)
		return
	}
	s.draining[old.id] = old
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
		view = append(view, map[string]any{"generation": id, "version": g.primary.version, "isolates": isolateCensus(pools, g)})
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

func isolateCensus(pools []*wire.PoolCensus, g *generation) any {
	if pools == nil {
		return nil
	}
	census := struct {
		Stateless poolCensus            `json:"stateless"`
		Services  map[string]poolCensus `json:"services"`
		Cells     map[string]poolCensus `json:"cells"`
	}{Services: map[string]poolCensus{}, Cells: map[string]poolCensus{}}
	for _, p := range pools {
		s := g.scripts[p.GetScript()]
		if p.GetGeneration() != g.id || s == nil {
			continue
		}
		switch {
		case p.GetCellPool():
			census.Cells[s.name] = poolOf(p)
		default:
			census.Services[s.name] = poolOf(p)
			if s == g.primary {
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

func (n *Node) Healthy(ctx context.Context) bool {
	if !n.eachTried() {
		return false
	}
	for _, s := range n.slots.engines {
		if s.idle > 0 {
			if s.process.Cold() || s.available() {
				return n.fleetReady.Load() && n.cells.handle.Healthy(ctx)
			}
			continue
		}
		if _, err := s.members[0].serving(); err == nil {
			return n.fleetReady.Load() && n.cells.handle.Healthy(ctx)
		}
	}
	return false
}

func (n *Node) eachTried() bool {
	return !n.slots.dedicated() || !slices.ContainsFunc(n.slots.ordered, func(app *appSlot) bool {
		return app.idle == 0 && !app.tried.Load()
	})
}

func (s *engineSlot) available() bool {
	i, err := s.process.Current()
	return err == nil && s.pressured.Load() != i
}

const stateWait = 2 * time.Second

func (n *Node) State(ctx context.Context) string {
	stats := n.cells.host.Stats()
	state := map[string]any{"ownership": n.config.Durable.Scheme(), "node": n.config.Name, "requests_running": stats.Workers}
	if n.config.LogDropped != nil {
		state["log_lines_dropped"] = n.config.LogDropped()
	}
	asking, cancel := context.WithTimeout(ctx, stateWait)
	snapshot, actorErr := n.cells.handle.Snapshot(asking)
	cancel()
	if actorErr == nil {
		report, _ := json.Marshal(snapshot.State)
		_ = json.Unmarshal(report, &state)
	} else {
		state["actor_error"] = actorErr.Error()
	}
	n.stateFields(state, snapshot, actorErr)
	state["parts"] = n.parts.view()
	connections, sockets := n.server.Connections()
	state["visitors"] = map[string]any{
		"connections": connections, "websockets": sockets,
		"unfinished_bytes": n.cells.unfinished.Usage(), "unread_bytes": n.cells.unread.Usage(),
	}
	state["cells"], state["engine_requests_refused"], state["engine_events_dropped"] = stats.Cells, stats.Refused, stats.Dropped
	state["cpu_limit_exceeded"] = n.slots.cpuLimitsView()
	settings := map[string]any{}
	for _, set := range n.config.Settings {
		settings[set.Name] = map[string]string{"value": set.Value, "from": set.From.String()}
	}
	state["settings"] = settings
	var refused, waited uint64
	for _, engine := range n.slots.engines {
		refused, waited = refused+engine.busy.refused.Load(), waited+engine.busy.waited.Load()
	}
	state["worker_requests_refused"], state["worker_requests_waited"] = refused, waited

	engines := n.slots.asked(ctx)
	if n.slots.dedicated() {
		rows := make(map[string]any, len(n.slots.ordered))
		for _, app := range n.slots.ordered {
			rows[app.id] = app.row(engines[app.engineSlot])
		}
		state["engines"] = rows
		if n.slots.servesCustomers {
			state["serves_customers"] = true
		}
	} else {
		engine := engines[n.first.engineSlot]
		maps.Copy(state, engine.fields)
		state["engine_restarts"] = n.first.process.Restarts()
		if engine.err == nil {
			state["engine_pid"] = engine.instance.Pid
		} else {
			state["engine_error"] = engine.err.Error()
		}
		if current := n.first.current.Load(); current != nil {
			state["generation"], state["version"], state["script"] = current.id, current.primary.version, current.primary.name
			deployment := n.first.deploymentView(current, engine.pools)
			if actorErr == nil {
				deployment["swapping"], deployment["cells"] = snapshot.Swapping, snapshot.Generations
			}
			state["deployment"] = deployment
		}
	}
	text, _ := json.Marshal(state)
	return string(text)
}

type engineView struct {
	instance *enginehost.Instance
	err      error
	fields   map[string]any
	pools    []*wire.PoolCensus
}

func (p *appSlots) asked(ctx context.Context) map[*engineSlot]engineView {
	views := make([]engineView, len(p.engines))
	var asking sync.WaitGroup
	for i, engine := range p.engines {
		asking.Go(func() { views[i] = engine.view(ctx) })
	}
	asking.Wait()
	of := make(map[*engineSlot]engineView, len(views))
	for i, engine := range p.engines {
		of[engine] = views[i]
	}
	return of
}

func (s *engineSlot) view(ctx context.Context) engineView {
	view := engineView{fields: map[string]any{
		"engine_requests_unanswered": s.process.Unanswered(),
		"engine_messages_invalid":    s.process.Invalid(),
		"worker_requests_refused":    s.busy.refused.Load(), "worker_requests_waited": s.busy.waited.Load(),
		"uploads": s.uploads.Usage(),
	}}
	if view.instance, view.err = s.process.Current(); view.err != nil {
		return view
	}
	usage := view.instance.Node.Usage()
	view.fields["engine_connection"] = map[string]any{
		"ops": usage.OpsOut, "streams": usage.Streams, "stream_bytes": usage.StreamData, "unsent_bytes": usage.Unsent,
		"line_held": usage.LineHeld,
	}
	asking, cancel := context.WithTimeout(ctx, stateWait)
	defer cancel()
	if pools, err := view.instance.Census(asking); err == nil {
		view.pools = append([]*wire.PoolCensus{}, pools...)
	}
	return view
}

func (s *appSlot) deploymentView(current *generation, pools []*wire.PoolCensus) map[string]any {
	return map[string]any{
		"version": current.primary.version, "prefix": current.primary.prefix, "generation": current.id, "scripts": current.versions(),
		"draining": s.surface.drainingView(pools), "isolates": isolateCensus(pools, current),
	}
}

func (s *appSlot) row(engine engineView) map[string]any {
	row := map[string]any{
		"host": s.hostname, "engine": s.name, "class": s.class.String(), "restarts": s.process.Restarts(), "ready": false,
		"cpu_limit_exceeded": s.cpuLimits.view(), "draining": s.surface.drainingView(engine.pools),
	}
	maps.Copy(row, engine.fields)
	if s.customer != "" {
		row["customer"] = s.customer
	}
	if engine.err != nil {
		row["cold"], row["error"] = s.process.Cold(), engine.err.Error()
		return row
	}
	row["pid"], row["instance"], row["pressured"] = engine.instance.Pid, engine.instance.ID, s.pressured.Load() == engine.instance
	if g := s.current.Load(); g != nil && g.instance == engine.instance {
		row["ready"], row["version"], row["generation"], row["isolates"] = true, g.primary.version, g.id, isolateCensus(engine.pools, g)
	}
	return row
}
