package peertunnel

import (
	"context"
	"log/slog"
	"net/http"
	"strings"

	"github.com/Cell-Objects/mitosis-go/go/internal/trace"
)

const callerSpanHeader = "X-Cells-Trace-Caller-Span"

func tracedRoundTrip(request *http.Request, conn http.RoundTripper) (*http.Response, error) {
	if !trace.Peers.On() {
		return conn.RoundTrip(request)
	}
	if caller := trace.SpanOf(request.Context()); caller != "" {
		request = request.Clone(request.Context())
		request.Header.Set(callerSpanHeader, caller)
	}
	return trace.Transport(trace.Peers, "peer.call", conn).RoundTrip(request)
}

func traceServe(ctx context.Context, r *http.Request) context.Context {
	if !trace.Peers.On() {
		return ctx
	}
	ctx = trace.Carry(ctx, r.Context())
	trace.Peers.Event(ctx, "peer.serve", trace.Cell(r.Header.Get(scopeHeader)), slog.String("path", r.URL.Path),
		slog.String("request_id", r.Header.Get(requestIDHeader)), slog.String("caller_span", peerCallerSpan(r.Header)), trace.In(r.Header))
	return ctx
}

func peerCallerSpan(header http.Header) string {
	id := header.Get(callerSpanHeader)
	prefix, sequence, ok := strings.Cut(id, "-")
	if !ok || len(prefix) == 0 || len(prefix) > 16 || len(sequence) == 0 || len(sequence) > 20 {
		return ""
	}
	for _, digit := range prefix {
		if !strings.ContainsRune("0123456789abcdef", digit) {
			return ""
		}
	}
	for _, digit := range sequence {
		if digit < '0' || digit > '9' {
			return ""
		}
	}
	return id
}
