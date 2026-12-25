package actor

import (
	"cmp"
	"context"
	"log/slog"
	"slices"

	"github.com/Cell-Objects/mitosis-go/go/internal/core/arith"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
)

const (
	drainPollMs    uint64 = 50
	preDrainPollMs uint64 = 5
)

type HandoverLimits struct {
	PatienceMs uint64
	StallMs    uint64
	TotalMs    uint64
}

type HandoverReport struct {
	Complete         bool
	HandedOff        uint64
	NotReady         []CellNotReady
	UnfinishedPublic int
	Status           DrainStatus
}

type CellNotReady struct {
	Cell       string `json:"cell"`
	Requests   uint   `json:"requests"`
	Websockets uint   `json:"websockets"`
	Reason     string `json:"reason"`
}

func (h *Handle) Handover(ctx context.Context, limits HandoverLimits, tick func(context.Context)) HandoverReport {
	env, log := h.opts.Env, h.opts.Log
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	started := env.MonoMs()
	deadline := arith.SatAddU64(started, limits.TotalMs)
	patience := min(arith.SatAddU64(started, limits.PatienceMs), deadline)
	h.BeginDraining()
	for h.PublicInFlight() > 0 && env.MonoMs() < patience && ctx.Err() == nil {
		_ = env.Sleep(ctx, preDrainPollMs)
	}

	report := HandoverReport{UnfinishedPublic: h.PublicInFlight()}
	if report.UnfinishedPublic > 0 {
		log.Warn("handing cells over while admitted requests are still running",
			"event", "shutdown_pre_drain_forced", "public_in_flight", report.UnfinishedPublic)
	}
	_ = h.Tell(MsgReleaseAll{})
	stall := min(arith.SatAddU64(env.MonoMs(), limits.StallMs), deadline)
	for ctx.Err() == nil {
		status, answered := within(ctx, env, option.Some(drainPollMs), func(ctx context.Context) option.Opt[DrainStatus] {
			status, err := h.DrainStatus(ctx)
			return option.Opt[DrainStatus]{Value: status, Ok: err == nil}
		})
		if answered && status.Ok {
			if status.Value.HandedOff > report.Status.HandedOff {
				stall = min(arith.SatAddU64(env.MonoMs(), limits.StallMs), deadline)
			}
			report.Status = status.Value
			if report.Complete = status.Value.HandoffComplete(); report.Complete {
				break
			}
		}
		now := env.MonoMs()
		if now >= stall {
			break
		}
		if tick != nil {
			tick(ctx)
		}
		_ = env.Sleep(ctx, min(drainPollMs, stall-now))
	}
	report.HandedOff = report.Status.HandedOff
	if !report.Complete {
		report.NotReady = h.notReady(ctx)
		log.Error("the handover left cells behind", "event", "shutdown_handoff_stalled",
			"handed_off", report.HandedOff, "not_ready", report.NotReady, "status", report.Status)
	}
	return report
}

func (h *Handle) notReady(ctx context.Context) []CellNotReady {
	ctx = context.WithoutCancel(ctx)
	got, finished := within(ctx, h.opts.Env, option.Some(drainPollMs), func(ctx context.Context) option.Opt[Snapshot] {
		snapshot, err := h.Snapshot(ctx)
		return option.Opt[Snapshot]{Value: snapshot, Ok: err == nil}
	})
	if !finished || !got.Ok {
		return nil
	}
	left := map[string]CellNotReady{}
	for _, cell := range got.Value.State.Residents {
		left[cell] = CellNotReady{Cell: cell, Reason: "waiting for its turn"}
	}
	for _, pin := range got.Value.Pins {
		row := CellNotReady{
			Cell: pin.Cell, Requests: pin.ActiveRequestCount,
			Websockets: pin.RegularWebsocketCount + pin.OutboundWebsocketCount,
		}
		switch {
		case pin.ActiveRequestCount > 0:
			row.Reason = "a request is still running"
		case pin.OutputGateCount > 0:
			row.Reason = "a write is not proven yet"
		default:
			row.Reason = "a socket is still open"
		}
		left[pin.Cell] = row
	}
	rows := make([]CellNotReady, 0, len(left))
	for _, row := range left {
		rows = append(rows, row)
	}
	slices.SortFunc(rows, func(x, y CellNotReady) int { return cmp.Compare(x.Cell, y.Cell) })
	return rows
}
