package hold

import (
	"context"
	"log/slog"

	"github.com/Cell-Objects/mitosis-go/go/internal/cellhost"
	"github.com/Cell-Objects/mitosis-go/go/internal/engine/wire"
	"github.com/Cell-Objects/mitosis-go/go/internal/trace"
)

func traceDecision(r *cellhost.Request, ev, outcome string, fault *wire.Error, ticket *wire.Ticket) {
	if !trace.Egress.On() {
		return
	}
	attrs := []slog.Attr{trace.Outcome(outcome), trace.In(ticket), slog.String("channel", ticket.GetChannel().String())}
	if r != nil {
		attrs = append(attrs, trace.Cell(r.Cell()), trace.Epoch(r.Epoch()), trace.ReqID(r.ReqID()), trace.Op(r.Message.GetOp()))
	}
	if fault != nil {
		attrs = append(attrs, slog.String("kind", fault.GetKind().String()), slog.String("message", fault.GetMessage()))
	}
	trace.Egress.Event(context.Background(), ev, attrs...)
}
