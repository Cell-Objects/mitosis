package cellcall

import (
	"context"
	"log/slog"

	"github.com/Cell-Objects/mitosis-go/go/internal/peertunnel"
	"github.com/Cell-Objects/mitosis-go/go/internal/trace"
)

func traceRoute(ctx context.Context, scope string, route *Route) {
	if !trace.Peers.On() {
		return
	}
	if route == nil {
		trace.Peers.Event(ctx, "peer.route", trace.Cell(scope), slog.String("route", "local"))
		return
	}
	trace.Peers.Event(ctx, "peer.route", trace.Cell(scope), slog.String("route", "remote"), trace.Peer(route.Node),
		trace.Epoch(route.Epoch), slog.String("addr", route.Addr))
}

func traceRetry(ctx context.Context, scope string, route Route, err error, decision string) {
	if trace.Peers.On() {
		trace.Peers.Event(ctx, "peer.retry", trace.Cell(scope), trace.Peer(route.Node), trace.Epoch(route.Epoch),
			trace.Outcome(decision), trace.Err(err))
	}
}

func traceAbort(peer peertunnel.Peer, scope string, id peertunnel.RequestID, cause string, err error) {
	if trace.Peers.On() {
		trace.Peers.Event(context.Background(), "peer.abort", trace.Cell(scope), trace.Peer(peer.Node),
			slog.String("request_id", id.String()), slog.String("cause", cause), trace.Err(err))
	}
}

func retryName(action retryAction) string {
	switch action {
	case retryStop:
		return "stop"
	case retryAfterWait:
		return "again after a wait"
	case retryNow:
		return "again"
	}
	return "again"
}
