package cellhost

import (
	"context"
	"log/slog"

	"github.com/Cell-Objects/mitosis-go/go/internal/engine/wire"
	"github.com/Cell-Objects/mitosis-go/go/internal/services/wake"
	"github.com/Cell-Objects/mitosis-go/go/internal/trace"
)

func traceSend(ctx context.Context, m *wire.ToEngine) {
	if !trace.Cells.On() {
		return
	}
	r := m.ProtoReflect()
	kind := "none"
	if field := r.WhichOneof(r.Descriptor().Oneofs().ByName("msg")); field != nil {
		kind = string(field.Name())
	}
	trace.Cells.Event(ctx, "cell.send", trace.Cell(m.GetCell()), trace.Epoch(m.GetEpoch()), trace.ReqID(m.GetReqId()),
		slog.String("kind", kind))
}

func requestAttrs(r *request) []slog.Attr {
	attrs := []slog.Attr{trace.ReqID(r.id)}
	if r.cell != nil {
		attrs = append(attrs, trace.Cell(r.cell.name), trace.Epoch(r.cell.epoch))
	}
	return attrs
}

func traceSettle(r *request, how string, failure *wire.Error, positions *wire.GatePositions) {
	if !trace.Cells.On() {
		return
	}
	attrs := append(requestAttrs(r), trace.Outcome(how))
	if failure != nil {
		attrs = append(attrs, slog.String("kind", failure.GetKind().String()), slog.String("message", failure.GetMessage()))
	}
	if positions != nil {
		attrs = append(attrs, trace.In(positions))
	}
	trace.Cells.Event(context.Background(), "cell.settle", attrs...)
}

func traceSaved(c *cell, position uint64, source string) {
	if trace.Cells.On() {
		trace.Cells.Event(context.Background(), "cell.saved", trace.Cell(c.name), trace.Epoch(c.epoch),
			slog.Uint64("position", position), slog.String("source", source))
	}
}

func traceAbort(r *request, how string, cut error) {
	if !trace.Cells.On() {
		return
	}
	trace.Cells.Event(context.Background(), "cell.abort_unsent", append(requestAttrs(r), trace.Outcome(how), trace.Err(cut))...)
}

func traceAlarm(m *wire.FromEngine, outcome string, alarm any) {
	if !trace.Cells.On() {
		return
	}
	trace.Cells.Event(context.Background(), "cell.alarm_moved", trace.Cell(m.GetCell()), trace.Epoch(m.GetEpoch()),
		trace.ReqID(m.GetReqId()), trace.Outcome(outcome), trace.In(alarm))
}

func traceConfirm(cell string, alarm wake.AlarmSnapshot, why string) {
	if !trace.Alarm.On() {
		return
	}
	attrs := []slog.Attr{trace.Cell(cell), slog.Bool("confirmed", why == "")}
	if why != "" {
		attrs = append(attrs, slog.String("reason", why))
	}
	if at, ok := alarm.AtMs(); ok {
		attrs = append(attrs, slog.Int64("at_ms", at))
	}
	if source, ok := alarm.Source(); ok {
		attrs = append(attrs, slog.Uint64("version_epoch", source.ID.Epoch), slog.Uint64("version_seq", source.ID.Sequence))
	}
	trace.Alarm.Event(context.Background(), "alarm.confirm", attrs...)
}

func traceArm(m *wire.FromEngine, outcome string) {
	if !trace.Cells.On() {
		return
	}
	trace.Cells.Event(context.Background(), "cell.arm_wake", trace.Cell(m.GetCell()), trace.Epoch(m.GetEpoch()),
		trace.ReqID(m.GetReqId()), trace.Outcome(outcome), trace.In(m.GetArmWake().GetAlarm()))
}

func traceHolds(r *request, holds int, err error) {
	if !trace.Cells.On() || holds == 0 {
		return
	}
	outcome := "written"
	if err != nil {
		outcome = "failed"
	}
	attrs := append(requestAttrs(r), trace.Outcome(outcome), slog.Int("holds", holds), trace.Err(err))
	trace.Cells.Event(context.Background(), "cell.await_holds", attrs...)
}

func traceRefused(m *wire.FromEngine, fault *wire.Error) {
	if !trace.Cells.On() {
		return
	}
	trace.Cells.Event(context.Background(), "cell.refused", trace.Cell(m.GetCell()), trace.Epoch(m.GetEpoch()),
		trace.ReqID(m.GetReqId()), trace.Op(m.GetOp()), slog.String("kind", fault.GetKind().String()),
		slog.String("message", fault.GetMessage()))
}

func traceLost(cells, requests int, cause error) {
	if !trace.Cells.On() {
		return
	}
	trace.Cells.Event(context.Background(), "cell.engine_lost", slog.Int("cells", cells), slog.Int("requests", requests), trace.Err(cause))
}
