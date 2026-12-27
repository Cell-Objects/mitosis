package fetch

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/url"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/egress/dial"
	"github.com/Cell-Objects/mitosis-go/go/internal/line"
	policyline "github.com/Cell-Objects/mitosis-go/go/internal/policy/line"
	"github.com/Cell-Objects/mitosis-go/go/internal/trace"
)

func roundTrip(transport http.RoundTripper, request *http.Request) (*http.Response, error) {
	if !trace.Egress.On() {
		return transport.RoundTrip(request)
	}
	return trace.Transport(trace.Egress, "egress.fetch.hop", transport).RoundTrip(request)
}

func traceRefused(ctx context.Context, h *hop, err error) {
	if trace.Egress.On() {
		trace.Egress.Event(ctx, "egress.fetch.refused", slog.String("url", trace.Called(h.url)), slog.Int("hop", len(h.previous)),
			trace.Err(err))
	}
}

func traceRedirect(ctx context.Context, h *hop, response *http.Response, again bool, err error) {
	if !trace.Egress.On() {
		return
	}
	decision := "final"
	switch {
	case err != nil:
		decision = "error"
	case again:
		decision = "follow"
	case response.StatusCode >= 300 && response.StatusCode < 400 && h.why != "not a redirect":
		decision = "hand_over"
	}
	attrs := []slog.Attr{slog.Int("status", response.StatusCode), trace.Outcome(decision), slog.String("why", h.why),
		slog.Int("hop", len(h.previous))}
	if locations := response.Header.Values("Location"); len(locations) > 0 {
		if to, err := dial.ParseURL(locations[0]); err == nil {
			attrs = append(attrs, slog.String("location", trace.Called(h.url.ResolveReference(to))))
		}
	}
	if again {
		attrs = append(attrs, slog.String("next", trace.Called(h.url)), slog.String("method", h.method))
	}
	trace.Egress.Event(ctx, "egress.fetch.redirect", append(attrs, trace.Err(err))...)
}

func traceProxy(r *http.Request, lookup func(*url.URL) (*url.URL, error)) (*url.URL, error) {
	proxy, err := lookup(r.URL)
	if trace.Egress.On() {
		shown := "direct"
		if proxy != nil {
			shown = proxy.String()
		}
		trace.Egress.Event(r.Context(), "egress.fetch.proxy", slog.String("host", r.URL.Host), slog.String("proxy", shown), trace.Err(err))
	}
	return proxy, err
}

func traceGivenUp(ctx context.Context, t *tenant, origin string, answer time.Duration) {
	if trace.Egress.On() {
		trace.Egress.Event(ctx, "egress.fetch.given_up", slog.String("tenant", t.name), slog.String("origin", origin),
			slog.Int64("silent_ms", answer.Milliseconds()), slog.String("end", policyline.Name(policyline.LineDead{By: policyline.Ping})))
	}
}

func traceBody(ctx context.Context) context.Context {
	if !trace.Egress.On() {
		return nil
	}
	return ctx
}

func (b *ResponseBody) traceEnd(outcome string, err error) {
	if b.trace == nil || !trace.Egress.On() || !b.told.CompareAndSwap(false, true) {
		return
	}
	reason := ""
	switch {
	case errors.Is(err, ErrTimeout):
		reason = "not_reached"
	case errors.Is(err, ErrTruncated):
		reason = "tls_truncated"
	}
	end := ""
	if e := line.Of(b.ex.ctx, err); e != nil && err != nil {
		end = policyline.Name(e)
	}
	trace.Egress.Event(b.trace, "egress.fetch.body.end", trace.Outcome(outcome), slog.Int64("bytes", b.read.Load()), slog.String("reason", reason),
		slog.String("end", end), trace.Err(err))
}
