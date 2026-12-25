package node

import (
	"context"
	"slices"
	"time"
)

var poolClock = time.Now()

func (s *engineSlot) touch() { s.lastUse.Store(int64(time.Since(poolClock))) }

func (s *engineSlot) loadedApps() []*appSlot {
	if s.idle == 0 {
		return s.members
	}
	s.activeMu.Lock()
	defer s.activeMu.Unlock()
	return slices.Clone(s.active)
}

type shardRequest struct {
	*generation
	engine *engineSlot
}

func (r *shardRequest) Release() {
	r.engine.touch()
	r.engine.admission.RUnlock()
}

func (n *Node) watchIdle(ctx context.Context, s *engineSlot) {
	tick := time.NewTicker(min(s.idle/2, time.Minute))
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			n.retireIdle(s)
		}
	}
}

func (n *Node) retireIdle(s *engineSlot) {
	if !s.admission.TryLock() {
		return
	}
	defer s.admission.Unlock()
	if time.Since(poolClock)-time.Duration(s.lastUse.Load()) < s.idle {
		return
	}
	i, err := s.process.Current()
	if err != nil || n.cells.host.Busy(i.Node) {
		return
	}
	r := s.replica
	r.mu.Lock()
	busy := len(r.open) > 0 || r.engine != i.ID
	repl := r.current
	r.mu.Unlock()
	if busy || repl == nil || !repl.AllTailsTiered() {
		return
	}
	u := i.Node.Usage()
	if u.OpsIn+u.OpsOut+u.Streams != 0 || u.Unsent != 0 || !s.process.Park(i) {
		return
	}
	s.activeMu.Lock()
	apps := s.active
	s.active = nil
	s.activeMu.Unlock()
	for _, app := range apps {
		app.loading.Lock()
		app.surface.replaced(0, "", "", false)
		app.current.Store(nil)
		app.deployed = nil
		app.failed = nil
		app.loading.Unlock()
	}
}
