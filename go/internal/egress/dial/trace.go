package dial

import (
	"context"
	"log/slog"
	"net/netip"

	"github.com/Cell-Objects/mitosis-go/go/internal/trace"
)

func traceAddr(t Target, addr netip.AddrPort, err error) error {
	if !trace.Egress.On() {
		return err
	}
	decision := "allowed"
	if err != nil {
		decision = "denied"
	}
	trace.Egress.Event(context.Background(), "egress.dial.addr", slog.String("tenant", t.Tenant), slog.String("host", t.Host),
		slog.Int("port", int(t.Port)), slog.String("addr", addr.String()), slog.Bool("redirect", t.Redirect),
		slog.String("channel", string(t.Channel)), trace.Outcome(decision), trace.Err(err))
	return err
}

func traceHost(t Target, stage string, err error) error {
	if !trace.Egress.On() {
		return err
	}
	decision := "allowed"
	if err != nil {
		decision = "denied"
	}
	trace.Egress.Event(context.Background(), "egress.dial.host", slog.String("stage", stage), slog.String("tenant", t.Tenant),
		slog.String("host", t.Host), slog.Int("port", int(t.Port)), slog.Bool("redirect", t.Redirect), slog.String("from", t.From),
		slog.String("channel", string(t.Channel)), trace.Outcome(decision), trace.Err(err))
	return err
}
