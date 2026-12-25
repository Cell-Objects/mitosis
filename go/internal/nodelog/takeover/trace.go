package takeover

import (
	"context"
	"log/slog"

	"github.com/Cell-Objects/mitosis-go/go/internal/trace"
)

func span(ctx context.Context, name string, attrs ...slog.Attr) (context.Context, *trace.Span) {
	if !trace.NodeLog.On() {
		return ctx, nil
	}
	return trace.NodeLog.Begin(ctx, name, attrs...)
}

func decided(ctx context.Context, ev, reason string, attrs ...slog.Attr) {
	if !trace.NodeLog.On() {
		return
	}
	trace.NodeLog.Event(ctx, ev, append(attrs, slog.String("reason", reason))...)
}

func (v verdict) String() string {
	switch v {
	case conclusive:
		return "conclusive"
	case undecided:
		return "undecided"
	case witness:
		return "witness"
	}
	return "unknown"
}

func (s standing) String() string {
	switch s {
	case claimed:
		return "claimed"
	case settled:
		return "settled"
	case moved:
		return "moved"
	}
	return "unknown"
}

func judged(ctx context.Context, held *claim, member string, epoch uint64, said verdict, entries int, reason string) {
	if said == undecided {
		held.why[member] = reason
	}
	decided(ctx, "nodelog.takeover.member", reason, slog.String("dead", held.dead), trace.Peer(member), trace.Epoch(epoch),
		slog.String("verdict", said.String()), slog.Int("entries", entries))
}
