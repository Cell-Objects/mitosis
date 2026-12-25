package leader

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
	"github.com/Cell-Objects/mitosis-go/go/internal/logtier"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
	"github.com/Cell-Objects/mitosis-go/go/internal/testhooks"
	"github.com/Cell-Objects/mitosis-go/go/internal/trace"
)

const (
	drainWait = 10 * time.Second
	flushWait = 3 * time.Second
)

func (m *Manager) closeGracefully(ctx context.Context, covered func(context.Context) (bool, error)) {
	why := "sealed"
	if trace.NodeLog.On() {
		ctx2, sp := trace.NodeLog.Begin(ctx, "nodelog.leader.close", slog.String("session", m.Session))
		ctx = ctx2
		defer func() { sp.End(slog.String("reason", why)) }()
	}
	transition, err := m.live.Begin(ctx)
	if err != nil {
		why = "record transition unavailable: " + err.Error()
		return
	}
	if !transition.BeginQuiescing() {
		transition.End()
		why = "already quiescing"
		return
	}
	m.mu.Lock()
	m.closing = true
	last := m.installed
	m.mu.Unlock()
	transition.End()
	if last == nil {
		why = "no ensemble was ever installed"
		return
	}
	last.degrade("graceful shutdown")
	testhooks.Pause("close.degraded", "", nil)

	m.poll(ctx, drainWait, 200*time.Millisecond, func() bool {
		return !last.inFlight() && m.Coverage.AllShippedTiered()
	})
	m.poll(ctx, flushWait, 100*time.Millisecond, func() bool { return !m.flushing() })

	transition, err = m.live.Begin(ctx)
	if err != nil {
		why = "record transition unavailable after the drain: " + err.Error()
		return
	}
	defer transition.End()
	publication, found, err := outcome.Get(transition.Current())
	current := publication.Log
	mayHaveFleetAcks := publication.MayHaveFleetAcks
	if err != nil || !found {
		m.Log.Warn("node-log close: no readable log record; nothing is sealed", logline.Error(err))
		why = "no readable log record"
		return
	}
	creditPending := last.inFlight() || m.flushing()
	perCellComplete := m.Coverage.AllTailsTiered()
	if perCellComplete && !creditPending {
		complete, err := covered(ctx)
		perCellComplete = err == nil && complete
	}
	testhooks.Pause("close.scanned", "", nil)
	if !logtier.GracefulSealAllowed(&current, last.record.Epoch, creditPending, perCellComplete) {
		m.Log.Info("node-log close: not sealable; record left open",
			"record_epoch", current.Epoch, "state", current.State.String(), "shipper_epoch", last.record.Epoch)
		why = fmt.Sprintf("not sealable: credit pending %v, per-cell complete %v, record epoch %d, state %s, shipper epoch %d",
			creditPending, perCellComplete, current.Epoch, current.State.String(), last.record.Epoch)
		return
	}
	current.State = logtier.LogStateSealed
	if err := transition.Publish(ctx, current, mayHaveFleetAcks); err != nil {
		m.Log.Warn("node-log close: seal not durable", "epoch", current.Epoch, logline.Error(err))
		why = "seal not durable: " + err.Error()
		return
	}
	testhooks.Pause("seal.published", "", func() string { return fmt.Sprintf("session=%s log_epoch=%d", m.Session, current.Epoch) })
	m.Log.Info("node-log close: sealed", "epoch", current.Epoch)
}

func (m *Manager) flushing() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.flushes > 0
}

func (m *Manager) poll(ctx context.Context, limit, every time.Duration, done func() bool) {
	for range limit / every {
		if done() || !sleep(ctx, m.Clock, every) {
			return
		}
	}
}

func sleep(ctx context.Context, clock Clock, d time.Duration) bool {
	fired, stop := clock.NewTimer(d)
	defer stop()
	select {
	case <-fired:
		return true
	case <-ctx.Done():
		return false
	}
}
