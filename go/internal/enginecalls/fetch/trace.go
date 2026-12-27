package fetch

import (
	"context"
	"errors"
	"log/slog"

	"github.com/Cell-Objects/mitosis-go/go/internal/cellhost"
	egress "github.com/Cell-Objects/mitosis-go/go/internal/egress/fetch"
	"github.com/Cell-Objects/mitosis-go/go/internal/engine/wire"
	"github.com/Cell-Objects/mitosis-go/go/internal/trace"
)

func traceBegin(ctx context.Context, r *cellhost.Request, call *wire.Fetch) (context.Context, *trace.Span) {
	if !trace.Egress.On() {
		return ctx, nil
	}
	head := call.GetHead()
	in := map[string]any{
		"method": head.GetMethod(), "url": head.GetUrl(), "redirect": call.GetRedirect().String(),
		"headers": head.GetHeaders(), "ticket": call.GetTicket() != nil,
	}
	if call.RedirectsLeft != nil {
		in["redirects_left"] = call.GetRedirectsLeft()
	}
	if b := call.GetBody(); b != nil {
		in["body"] = b
	}
	return trace.Egress.Begin(ctx, "egress.fetch", trace.Cell(r.Cell()), trace.Epoch(r.Epoch()), trace.ReqID(r.ReqID()), trace.In(in))
}

func traceEnd(span *trace.Span, outcome string, response *egress.Response, fault *wire.Error, cause error) {
	if !span.On() {
		return
	}
	attrs := []slog.Attr{trace.Outcome(outcome)}
	if response != nil {
		attrs = append(attrs, trace.Out(map[string]any{
			"status": response.Status, "redirects": response.Redirects, "url": response.URL, "headers": response.Header,
		}))
	}
	if fault != nil {
		attrs = append(attrs, slog.String("kind", fault.GetKind().String()), slog.String("message", fault.GetMessage()))
	}
	if cause != nil {
		if inner := errors.Unwrap(cause); inner != nil {
			cause = inner
		}
		attrs = append(attrs, trace.Err(cause))
	}
	span.End(attrs...)
}
