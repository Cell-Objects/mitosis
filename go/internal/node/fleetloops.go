package node

import (
	"context"
	"sync"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/actor"
	"github.com/Cell-Objects/mitosis-go/go/internal/enginehost"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/leases/capacity"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/leases/draintoken"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/leases/fleetloop"
	"github.com/Cell-Objects/mitosis-go/go/internal/ingress/optoken"
	"github.com/Cell-Objects/mitosis-go/go/internal/ingress/shutdown"
	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/drain"
)

type fleetLoops struct {
	sample *fleetloop.Sampler
	gate   *fleetloop.ReadyGate
}

func (n *Node) makeFleetLoops() fleetLoops {
	c := n.cells
	return fleetLoops{
		sample: connect(n.parts, &fleetloop.Sampler{
			Sample: c.fleet.reader, Node: fleetNode{n}, NodeID: c.node, Clock: c.env,
			IntervalMs: fleetloop.SampleIntervalMs(c.settings.rebalanceMs), LeaseTTLMs: c.leaseTTLMs,
			Balance: c.settings.rebalanceMs > 0, Logger: n.log,
		}),
		gate: connect(n.parts, &fleetloop.ReadyGate{
			Tokens: c.fleet.store, TokenWatch: c.fleet.tokens, TokenTTLMs: c.fleet.tokenTTLMs, Peers: c.fleet.reader, NodeID: c.node, WallMs: c.env.WallMs,
			MaxRestoring: uint64(c.settings.activations), ReportAfter: c.settings.readyGate, Logger: n.log,
		}),
	}
}

func (n *Node) runFleetLoops(ctx context.Context, operator *optoken.Gate, made fleetLoops) (wait func()) {
	c := n.cells
	var loops sync.WaitGroup
	start := loops.Go
	start(func() { n.openReadiness(ctx, made.gate) })
	start(func() { made.sample.Run(ctx) })
	start(func() { c.sampler.run(ctx, c.handle) })
	for _, slot := range n.slots.engines {
		start(func() {
			slot.replica.pruneLocalCache(ctx, c.settings.localCacheMax/uint64(len(n.slots.engines)), localCachePrunePeriod)
		})
	}
	if !n.slots.dedicated() {
		start(func() { n.watchEngine(ctx, c.settings.engineDown) })
	}
	start(func() { operator.Run(ctx, n.log) })
	return loops.Wait
}

func (n *Node) openReadiness(ctx context.Context, gate *fleetloop.ReadyGate) {
	c := n.cells
	if c.settings.readyGate == 0 {
		n.fleetReady.Store(true)
		return
	}
	began := time.Now()
	err := gate.Wait(ctx)
	traceReadiness(ctx, true, began, err)
	if err == nil {
		n.fleetReady.Store(true)
	}
}

type fleetNode struct{ n *Node }

func (f fleetNode) FleetLeasesSampled(issuedMonoMs, receivedMs uint64, sample capacity.View) {
	_ = f.n.cells.handle.Tell(actor.MsgFleetLeasesSampled{IssuedMonoMs: issuedMonoMs, ReceivedMs: receivedMs, Peers: sample.Peers})
	f.n.cells.alarms.fleetSampled(receivedMs, sample)
}

func (f fleetNode) MayDonate() bool {
	return f.n.fleetReady.Load() && !f.n.server.Draining() && !f.n.cells.fleet.live.RebalancePaused.Load()
}

func (f fleetNode) HandoffsInFlight(ctx context.Context) (uint, error) {
	status, err := f.n.cells.handle.DrainStatus(ctx)
	return status.Quiescing + status.Evicting + status.Releasing + status.Adopting, err
}

func (f fleetNode) Rebalance(cells uint) { _ = f.n.cells.handle.Tell(actor.MsgRebalance{Cells: cells}) }

type drainToken struct {
	n      *Node
	client *draintoken.Client
}

func (n *Node) drainToken() shutdown.Token {
	return drainToken{n, draintoken.New(n.cells.tokenOptions(n.parts, n.log))}
}

func (t drainToken) Acquire(ctx context.Context) shutdown.Hold {
	c := t.n.cells
	var baseline []drain.RestorationBaseline
	if peers, err := c.fleet.reader.Peers(ctx); err != nil {
		t.n.log.Warn("the donor could not snapshot the pre-drain restore baseline", "event", "drain_restoration_baseline_unavailable", logline.Error(err))
	} else {
		baseline = draintoken.Baseline(peers, c.env.WallMs())
	}
	maximum := uint64(0)
	for _, peer := range baseline {
		maximum = max(maximum, peer.Restoring)
	}
	t.n.log.Info("captured the pre-drain restore baseline", "event", "drain_restoration_baseline", "nodes", len(baseline), "maximum", maximum)
	wait := time.Duration(0)
	if deadline, bounded := ctx.Deadline(); bounded {
		wait = time.Until(deadline)
	}
	hold, ok := t.client.Acquire(ctx, wait, baseline)
	if !ok {
		return nil
	}
	return tokenHold{client: t.client, hold: hold}
}

type tokenHold struct {
	client *draintoken.Client
	hold   *draintoken.Hold
}

func (h tokenHold) RenewDue() bool                 { return h.hold.RenewDue() }
func (h tokenHold) Renew(ctx context.Context) bool { return h.client.Renew(ctx, h.hold) }
func (h tokenHold) Release(ctx context.Context)    { h.client.Release(ctx, h.hold) }

func (n *Node) watchEngine(ctx context.Context, bound time.Duration) {
	down, err := awaitEngineGone(ctx, n.first.process, bound)
	if err == nil {
		return
	}
	n.log.Error("no engine has served for too long; the node gives up its cells", "event", "engine_unavailable_fence",
		"down_ms", down.Milliseconds(), "bound_ms", bound.Milliseconds(), "variable", engineDownVariable, logline.Error(err))
	_ = n.cells.handle.Tell(actor.MsgEngineLost{Reason: "no engine has served for " + bound.String() + ": " + err.Error()})
}

type watchedEngine interface {
	Current() (*enginehost.Instance, error)
	Restarts() uint64
}

func awaitEngineGone(ctx context.Context, slot watchedEngine, bound time.Duration) (time.Duration, error) {
	tick := time.NewTicker(min(time.Second, bound/4))
	defer tick.Stop()
	var down time.Time
	restarts := slot.Restarts()
	for {
		select {
		case <-ctx.Done():
			return 0, nil
		case <-tick.C:
		}
		_, err := slot.Current()
		came := slot.Restarts()
		switch {
		case err == nil || came != restarts:
			down, restarts = time.Time{}, came
			continue
		case down.IsZero():
			down = time.Now()
		}
		if since := time.Since(down); since >= bound {
			return since, err
		}
	}
}
