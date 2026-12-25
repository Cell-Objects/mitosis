package kv

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/Cell-Objects/mitosis-go/go/internal/cellhost"
	"github.com/Cell-Objects/mitosis-go/go/internal/engine/wire"
	"github.com/Cell-Objects/mitosis-go/go/internal/trace"
)

func traceBegin(ctx context.Context, r *cellhost.Request) (context.Context, *trace.Span) {
	if !trace.Egress.On() {
		return ctx, nil
	}
	call := r.Message.GetKvBlob()
	return trace.Egress.Begin(ctx, "egress.kv", trace.Cell(r.Cell()), trace.Epoch(r.Epoch()), trace.ReqID(r.ReqID()),
		slog.String("mode", call.GetMode().String()), trace.In(map[string]any{"request": string(call.GetRequestJson()), "value": call.GetValue()}))
}

func traceEnd(span *trace.Span, result *wire.KvBlobReply, fault *wire.Error) {
	if !span.On() {
		return
	}
	if fault != nil {
		span.End(trace.Outcome("failed"), slog.String("kind", fault.GetKind().String()), slog.String("message", fault.GetMessage()))
		return
	}
	out := map[string]any{}
	switch answer := result.GetResult().(type) {
	case *wire.KvBlobReply_Json:
		out["json"] = string(answer.Json)
	case *wire.KvBlobReply_Bytes:
		out["bytes"] = answer.Bytes
	default:
		out["result"] = fmt.Sprintf("%T", answer)
	}
	span.End(trace.Outcome("answered"), trace.Out(out))
}
