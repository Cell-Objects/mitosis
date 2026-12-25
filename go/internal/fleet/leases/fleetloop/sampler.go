package fleetloop

import (
	"context"
	"log/slog"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/core/arith"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/coretypes"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/leases/capacity"
	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/rebalance"
	"github.com/Cell-Objects/mitosis-go/go/internal/trace"
)

const (
	BatchCells                 = 32
	FormatGateSampleMs         = 5_000
	DefaultRebalanceIntervalMs = 5_000

	loadSamplePeriodMs = 1_000
)

type Clock interface {
	WallMs() uint64
	MonoMs() uint64
}

type Sample interface {
	Shared(ctx context.Context) (capacity.View, error)
}

type Node interface {
	FleetLeasesSampled(issuedMonoMs, receivedMs uint64, peers []coretypes.CapacityPeer)
	MayDonate() bool
	HandoffsInFlight(ctx context.Context) (uint, error)
	Rebalance(cells uint)
}

type Sampler struct {
	Sample     Sample `required:"reads the fleet's load"`
	Node       Node   `required:"tells the actor the fleet's load and moves cells"`
	NodeID     string
	Clock      Clock `required:"judges how old the sample is"`
	IntervalMs uint64
	LeaseTTLMs uint64
	Balance    bool
	Logger     *slog.Logger

	settledAfterMs uint64
}

func SampleIntervalMs(rebalanceIntervalMs uint64) uint64 {
	if rebalanceIntervalMs == 0 {
		return FormatGateSampleMs
	}
	return rebalanceIntervalMs
}

func (s *Sampler) Run(ctx context.Context) {
	ctx, span := trace.Fleet.Begin(ctx, "fleet.fleetloop.sampler", slog.String("node", s.NodeID),
		slog.Uint64("interval_ms", s.IntervalMs), slog.Uint64("lease_ttl_ms", s.LeaseTTLMs), slog.Bool("balance", s.Balance))
	if span.On() {
		defer span.End()
	}
	every(ctx, time.Duration(s.IntervalMs)*time.Millisecond, func() bool {
		s.tick(ctx)
		return true
	})
}

func (s *Sampler) tick(ctx context.Context) {
	now, issued := s.Clock.WallMs(), s.Clock.MonoMs()
	view, err := s.Sample.Shared(ctx)
	if ctx.Err() != nil {
		return
	}
	if err != nil {
		s.logger().InfoContext(ctx, "", "event", "fleet_sample_failed", logline.ErrorString(logline.Chain(err)))
		view = capacity.View{TakenMs: now}
	} else {
		s.Node.FleetLeasesSampled(issued, s.Clock.WallMs(), view.Peers)
	}
	if trace.Fleet.On() {
		trace.Fleet.Event(ctx, "fleet.fleetloop.sample", slog.Uint64("now_ms", now), slog.Uint64("issued_mono_ms", issued),
			slog.Uint64("taken_ms", view.TakenMs), slog.Uint64("view_age_ms", arith.SatSubU64(now, view.TakenMs)),
			slog.Int("peers", len(view.Peers)), slog.Int("left_out", view.LeftOut), trace.Err(err))
	}
	if !s.Balance || !s.Node.MayDonate() {
		if trace.Fleet.On() {
			reason := "may_not_donate"
			if !s.Balance {
				reason = "balance_off"
			}
			trace.Fleet.Event(ctx, "fleet.fleetloop.balance", trace.Outcome(reason))
		}
		return
	}
	inFlight, err := s.Node.HandoffsInFlight(ctx)
	if err != nil || inFlight >= BatchCells {
		if trace.Fleet.On() {
			reason := "in_flight_full"
			if err != nil {
				reason = "in_flight_unknown"
			}
			trace.Fleet.Event(ctx, "fleet.fleetloop.balance", trace.Outcome(reason), slog.Uint64("in_flight", uint64(inFlight)),
				trace.Err(err))
		}
		return
	}
	cells, ok := rebalance.Surplus(view.Peers, s.NodeID, view.TakenMs, s.LeaseTTLMs, s.settledAfterMs, BatchCells-inFlight)
	if !ok {
		if trace.Fleet.On() {
			trace.Fleet.Event(ctx, "fleet.fleetloop.balance", trace.Outcome("no_surplus"), slog.Uint64("in_flight", uint64(inFlight)),
				slog.Uint64("taken_ms", view.TakenMs), slog.Uint64("settled_after_ms", s.settledAfterMs))
		}
		return
	}
	s.logger().InfoContext(ctx, "handing idle cells to peers below their ownership target", "event", "rebalance_batch", "cells", cells)
	s.Node.Rebalance(cells)
	s.settledAfterMs = arith.SatAddU64(now, loadSamplePeriodMs)
	if trace.Fleet.On() {
		trace.Fleet.Event(ctx, "fleet.fleetloop.balance", trace.Outcome("batch"), slog.Uint64("cells", uint64(cells)),
			slog.Uint64("in_flight", uint64(inFlight)), slog.Uint64("settled_after_ms", s.settledAfterMs))
	}
}

func (s *Sampler) logger() *slog.Logger {
	if s.Logger == nil {
		return slog.Default()
	}
	return s.Logger
}

func every(ctx context.Context, period time.Duration, tick func() bool) {
	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		}
		if ctx.Err() != nil {
			return
		}
		started := time.Now()
		if !tick() {
			return
		}
		timer.Reset(max(period-time.Since(started), 0))
	}
}
