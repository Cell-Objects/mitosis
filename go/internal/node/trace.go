package node

import (
	"context"
	"log/slog"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/actor"
	"github.com/Cell-Objects/mitosis-go/go/internal/ingress"
	"github.com/Cell-Objects/mitosis-go/go/internal/trace"
)

func traceWorker(ctx context.Context, reqID, generation uint64) {
	if trace.Ingress.On() {
		trace.Ingress.Event(ctx, "ingress.fetch_worker", trace.ReqID(reqID), trace.Generation(generation))
	}
}

func traceReload(ctx context.Context, slot *appSlot, force bool, began time.Time, outcome ingress.Reload) {
	if trace.Node.On() {
		engine := engineID
		if slot.engineSlot != nil {
			engine = slot.name
		}
		trace.Node.Event(ctx, "node.reload", slog.String("app", slot.id), slog.String("engine", engine), trace.In(map[string]any{"force": force}), trace.Out(outcome),
			trace.Outcome(outcome.Outcome), trace.Dur(time.Since(began)))
	}
}

func traceGenerationChanged(message actor.MsgGenerationChanged, err error) {
	if trace.Node.On() {
		trace.Node.Event(context.Background(), "node.generation_changed", trace.Generation(message.Generation),
			trace.In(message), trace.Err(err))
	}
}

func traceCronCall(ctx context.Context, cell, url string, attempt int, began time.Time, err error) {
	if trace.Node.On() {
		outcome := "answered"
		if err != nil {
			outcome = "failed"
		}
		trace.Node.Event(ctx, "node.cron_call", trace.Cell(cell), slog.String("url", url), slog.Int("attempt", attempt),
			trace.Outcome(outcome), trace.Dur(time.Since(began)), trace.Err(err))
	}
}

func traceSample(sample actor.HostSample, engineFigures bool) {
	if trace.Node.On() {
		trace.Node.Event(context.Background(), "node.sample", trace.Out(sample), slog.Bool("engine_figures", engineFigures))
	}
}

func traceShedding(engine string, shedding bool, err error) {
	if trace.Node.On() {
		trace.Node.Event(context.Background(), "node.shedding", slog.String("engine", engine), slog.Bool("shedding", shedding), trace.Err(err))
	}
}

func traceReadiness(ctx context.Context, gated bool, began time.Time, err error) {
	if trace.Node.On() {
		outcome := "open"
		if err != nil {
			outcome = "closed"
		}
		trace.Node.Event(ctx, "node.ready_gate", slog.Bool("gated", gated), trace.Outcome(outcome), trace.Dur(time.Since(began)), trace.Err(err))
	}
}
