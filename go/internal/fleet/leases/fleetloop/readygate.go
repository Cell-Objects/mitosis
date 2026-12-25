package fleetloop

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/core/arith"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/coretypes"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/leases/draintoken"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/stopwatch"
	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/drain"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
	"github.com/Cell-Objects/mitosis-go/go/internal/trace"
)

const DefaultReadyReportAfter = 120 * time.Second

type Peers interface {
	Peers(ctx context.Context) ([]coretypes.CapacityPeer, error)
}

type ReadyGate struct {
	Tokens       draintoken.Bucket `required:"says whether another node is leaving"`
	TokenWatch   *stopwatch.Watch  `required:"judges another node's token by this node's stopwatch, as the donor does"`
	TokenTTLMs   uint64
	Peers        Peers `required:"says whether other nodes still restore cells"`
	NodeID       string
	WallMs       func() uint64 `required:"judges whether a lease has run out"`
	MaxRestoring uint64
	ReportAfter  time.Duration
	Logger       *slog.Logger
}

func (g *ReadyGate) Wait(ctx context.Context) (err error) {
	logger := g.Logger
	if logger == nil {
		logger = slog.Default()
	}
	started := time.Now()
	reported, opened, named := false, false, false
	ctx, span := trace.Fleet.Begin(ctx, "fleet.fleetloop.ready_gate", slog.String("node", g.NodeID),
		slog.Uint64("max_restoring", g.MaxRestoring), slog.Duration("report_after", g.ReportAfter))
	if span.On() {
		defer func() {
			outcome := "open"
			if !opened {
				outcome = "gave_up"
			}
			span.End(trace.Outcome(outcome), slog.Bool("reported", reported), trace.Err(err))
		}()
	}
	every(ctx, time.Second, func() bool {
		holder, reason, unsettled, damaged := g.check(ctx)
		if damaged != nil && damaged.FreeMs != 0 && !named {
			named = true
			logger.WarnContext(ctx, "the drain token does not decode, and a donor may hold it; readiness waits until nobody has rewritten it for its lifetime",
				"event", "drain_token_undecodable", "key", draintoken.Key, "age_ms", arith.SatSubU64(g.WallMs(), damaged.WrittenMs),
				"waits_ms", arith.SatSubU64(damaged.FreeMs, g.WallMs()), logline.Error(damaged.Cause))
		}
		waited := time.Since(started)
		if !unsettled {
			opened = true
			logger.InfoContext(ctx, "the fleet is settled; serving readiness is open", "event", "ready_gate_open",
				"readiness_reason", reason, "waited_ms", waited.Milliseconds())
			return false
		}
		if waited >= g.ReportAfter && !reported && ctx.Err() == nil {
			reported = true
			logger.WarnContext(ctx, "the fleet is not settled; readiness stays closed", "event", "ready_gate_expired",
				"holder", holder, "reason", reason, "waited_ms", waited.Milliseconds())
		}
		return true
	})
	if !opened {
		return ctx.Err()
	}
	return nil
}

func (g *ReadyGate) check(ctx context.Context) (holder, reason string, unsettled bool, damaged *draintoken.UndecodableError) {
	var current draintoken.Current
	var tokenErr error
	var read sync.WaitGroup
	read.Go(func() {
		current, _, tokenErr = outcome.Get(draintoken.Read(ctx, g.Tokens, g.TokenWatch, g.WallMs(), cmp.Or(g.TokenTTLMs, draintoken.TTLMs)))
	})
	peers, peersErr := g.Peers.Peers(ctx)
	read.Wait()
	now := g.WallMs()
	if trace.Fleet.On() {
		defer func() {
			attrs := []slog.Attr{trace.Outcome(reason), slog.Bool("blocked", unsettled), slog.String("holder", holder),
				slog.Uint64("now_ms", now), slog.Int("peers", len(peers)), slog.Any("token_err", tokenErr),
				slog.Any("peers_err", peersErr)}
			if current.Token != nil {
				attrs = append(attrs, slog.String("stored_holder", current.Token.Node),
					slog.Uint64("holder_expires_ms", current.Token.ExpiresMs))
			}
			trace.Fleet.Event(ctx, "fleet.fleetloop.ready_gate.check", attrs...)
		}()
	}
	holder = ""
	if current.Token != nil {
		holder = current.Token.Node
	}
	if tokenErr != nil || peersErr != nil {
		errors.As(tokenErr, &damaged)
		return holder, fmt.Sprintf("%T", drain.FleetUnsettledUnreadable{}), true, damaged
	}
	if status, unsettled := drain.FleetStatus(current.Token, g.NodeID, now, peers, g.MaxRestoring).Get(); unsettled {
		return holder, fmt.Sprintf("%T%+v", status, status), true, nil
	}
	if drain.JoiningContributesSuccessorCapacity(peers, g.NodeID, now) {
		return "", "successor_capacity", false, nil
	}
	return "", "fleet_settled", false, nil
}
