package leader

import (
	"context"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
)

const (
	maintenanceTick  = 30 * time.Second
	postureTick      = 250 * time.Millisecond
	fragmentTick     = 600 * time.Second
	stuckPhaseNotice = 60 * time.Second

	repairMin = time.Second
	repairMax = 10 * time.Second
)

type Keeper interface {
	SweepDeadLeaders(ctx context.Context) error
	GCBundles(ctx context.Context) error
	BundlesCovered(ctx context.Context) (bool, error)
}

type ticker struct {
	clock Clock
	every time.Duration
	next  time.Duration
}

func (t *ticker) wait(stop <-chan struct{}) bool {
	fired, release := t.clock.NewTimer(max(t.next-t.clock.Now(), 0))
	defer release()
	select {
	case <-fired:
	case <-stop:
	}
	select {
	case <-stop:
		return false
	default:
	}
	t.next = t.clock.Now() + t.every
	return true
}

func (m *Manager) maintain(roots *tasks, keeper Keeper, fleet bool) {
	if !fleet {
		return
	}
	type phase struct {
		name string
		work func(context.Context) error
	}
	phases := []phase{
		{"maintain", m.Maintain},
		{"dead-leader sweep", keeper.SweepDeadLeaders},
		{"bundle GC", keeper.GCBundles},
	}
	tick := ticker{clock: m.Clock, every: maintenanceTick}
	for tick.wait(roots.stopping) {
		for _, phase := range phases {
			if err := m.watched(roots.ctx, phase.name, phase.work); err != nil {
				m.Log.Warn("log maintenance phase failed", "phase", phase.name, logline.Error(err))
			}
		}
	}
}

func (m *Manager) watched(ctx context.Context, name string, work func(context.Context) error) error {
	started := monoMs(m.Clock)
	finished := make(chan error, 1)
	go func() { finished <- work(ctx) }()
	for {
		fired, release := m.Clock.NewTimer(stuckPhaseNotice)
		select {
		case err := <-finished:
			release()
			return err
		case <-fired:
			m.Log.Warn("log maintenance phase has not returned; the ticker is blocked behind it (#490)",
				"phase", name, "stuck_ms", monoMs(m.Clock)-started)
		}
	}
}

func (m *Manager) watchPosture(roots *tasks) {
	tick := ticker{clock: m.Clock, every: postureTick}
	var broken bool
	var brokenSince uint64
	lastTry := m.Clock.Now() - 2*repairMin
	interval := repairMin
	for tick.wait(roots.stopping) {
		m.ProbeFollowers()
		m.EvictGrayFollowers()
		if m.Healthy() {
			if broken {
				m.Log.Info("fleet posture repaired", "event", "posture_repair",
					"degraded_ms", monoMs(m.Clock)-brokenSince)
			}
			broken, interval = false, repairMin
			continue
		}
		if !broken {
			broken, brokenSince = true, monoMs(m.Clock)
		}
		if m.Clock.Now()-lastTry < interval {
			continue
		}
		lastTry = m.Clock.Now()
		before := m.Epoch()
		if err := m.Maintain(roots.ctx); err != nil {
			m.Log.Warn("posture repair failed", logline.Error(err))
		}
		switch {
		case m.Epoch() != before && !m.Healthy():
			interval = min(2*interval, repairMax)
		case m.lonelyPass.Load():
			interval = min(2*interval, maintenanceTick)
		default:
			interval = repairMin
		}
	}
}

func collectFragments(owner *tasks, clock Clock, store Fragments) {
	tick := ticker{clock: clock, every: fragmentTick}
	for tick.wait(owner.stopping) {
		store.GCFragments(owner.ctx)
	}
}
