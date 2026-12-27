package ingress

import (
	"log/slog"

	"github.com/Cell-Objects/mitosis-go/go/internal/line"
	policyline "github.com/Cell-Objects/mitosis-go/go/internal/policy/line"
	"github.com/Cell-Objects/mitosis-go/go/internal/trace"
)

func (x *exchange) traceReply(status int, body string) {
	if trace.Ingress.On() {
		trace.Ingress.Event(x.ctx, "ingress.reply", slog.Int("status", status), slog.String("path", x.path), x.numbered.traced(), trace.Out(body))
	}
}

func (x *exchange) traceRefused(reason string) {
	if trace.Ingress.On() {
		trace.Ingress.Event(x.ctx, "ingress.refused", slog.String("reason", reason), slog.String("path", x.path))
	}
}

func (x *exchange) traceWorkerError(err error) {
	if trace.Ingress.On() {
		trace.Ingress.Event(x.ctx, "ingress.worker_error", slog.String("path", x.path), x.numbered.traced(), trace.Err(err))
	}
}

func (x *exchange) traceHandshake(outcome, detail string) {
	if trace.WS.On() {
		trace.WS.Event(x.ctx, "ws.handshake", trace.Outcome(outcome), slog.String("path", x.path), slog.String("detail", detail))
	}
}

func (x *exchange) traceEnded() {
	if !trace.Ingress.On() || x.ctx.Err() == nil {
		return
	}
	if end := line.Of(x.ctx, nil); end != nil {
		trace.Ingress.Event(x.ctx, "ingress.ended", slog.String("end", policyline.Name(end)), slog.String("path", x.path))
	}
}
