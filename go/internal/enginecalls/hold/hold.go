package hold

import (
	"context"
	"errors"
	"log/slog"
	"sync/atomic"

	"github.com/Cell-Objects/mitosis-go/go/internal/actor"
	"github.com/Cell-Objects/mitosis-go/go/internal/cellhost"
	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/engine/conn"
	"github.com/Cell-Objects/mitosis-go/go/internal/engine/wire"
	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
)

type Gate interface {
	DispatchGate(ctx context.Context, cell string, ticket actor.GateTicket) error
}

func Counted(gate Gate) (counted Gate, busy func() int) {
	c := &countedGate{gate: gate}
	return c, func() int { return int(c.holds.Load()) }
}

type countedGate struct {
	gate  Gate
	holds atomic.Int64
}

func (c *countedGate) DispatchGate(ctx context.Context, cell string, ticket actor.GateTicket) error {
	c.holds.Add(1)
	defer c.holds.Add(-1)
	return c.gate.DispatchGate(ctx, cell, ticket)
}

func Register(host *cellhost.Host, gate Gate, log *slog.Logger) {
	if log == nil {
		log = slog.Default()
	}
	host.HandleRequests(cellhost.KindHoldOutput, cellhost.RequestFunc(func(ctx context.Context, r *cellhost.Request) {
		fault := Check(ctx, gate, r, r.Message.GetHoldOutput().GetTicket())
		if fault != nil {
			log.Warn("refused a held output", "event", "hold_output_refused", "cell", r.Cell(), "epoch", r.Epoch(),
				"req_id", r.ReqID(), logline.ErrorText(fault.GetKind().String()), "reason", fault.GetMessage())
		}
		_ = r.Reply(&wire.ToEngine{Msg: &wire.ToEngine_HoldOutputReply{HoldOutputReply: &wire.HoldOutputReply{Error: fault}}})
	}))
}

func Check(ctx context.Context, gate Gate, r *cellhost.Request, ticket *wire.Ticket) *wire.Error {
	fault := check(ctx, gate, r, ticket)
	if fault == nil {
		traceDecision(r, "egress.hold", "released", nil, ticket)
	} else {
		traceDecision(r, "egress.hold", "refused", fault, ticket)
	}
	return fault
}

func check(ctx context.Context, gate Gate, r *cellhost.Request, ticket *wire.Ticket) *wire.Error {
	held, err := r.Ticket(ticket)
	switch {
	case errors.Is(err, cellhost.ErrNotResident):
		return &wire.Error{Kind: wire.ErrorKind_ERROR_KIND_NOT_FOUND, Message: err.Error()}
	case err != nil:
		return &wire.Error{Kind: wire.ErrorKind_ERROR_KIND_INVALID_ARGUMENT, Message: err.Error()}
	}
	err = gate.DispatchGate(ctx, r.Cell(), held)
	if err == nil {
		return nil
	}
	if ctx.Err() != nil {
		var withdrawn *conn.AbortedError
		if errors.As(context.Cause(ctx), &withdrawn) {
			return &wire.Error{Kind: wire.ErrorKind_ERROR_KIND_CANCELLED, Message: "the hold was withdrawn"}
		}
		return &wire.Error{Kind: wire.ErrorKind_ERROR_KIND_DISCONNECTED, Message: "the engine is gone"}
	}
	var route actor.RouteError
	if errors.As(err, &route) {
		if kind, ok := verdicts[route.Kind]; ok {
			return &wire.Error{Kind: kind, Message: err.Error()}
		}
	}
	return &wire.Error{Kind: wire.ErrorKind_ERROR_KIND_GATE_REFUSED, Message: err.Error()}
}

var verdicts = map[core.RequestError]wire.ErrorKind{
	core.RequestErrorNodeUnavailable:    wire.ErrorKind_ERROR_KIND_NODE_UNAVAILABLE,
	core.RequestErrorResolveFailed:      wire.ErrorKind_ERROR_KIND_RESOLVE_FAILED,
	core.RequestErrorAcquireFailed:      wire.ErrorKind_ERROR_KIND_ACQUIRE_FAILED,
	core.RequestErrorRestoreFailed:      wire.ErrorKind_ERROR_KIND_RESTORE_FAILED,
	core.RequestErrorRuntimeFailed:      wire.ErrorKind_ERROR_KIND_RUNTIME_FAILED,
	core.RequestErrorPublishFailed:      wire.ErrorKind_ERROR_KIND_PUBLISH_FAILED,
	core.RequestErrorNodeFenced:         wire.ErrorKind_ERROR_KIND_NODE_FENCED,
	core.RequestErrorPeerIncompatible:   wire.ErrorKind_ERROR_KIND_PEER_INCOMPATIBLE,
	core.RequestErrorCapacityExhausted:  wire.ErrorKind_ERROR_KIND_CAPACITY_EXHAUSTED,
	core.RequestErrorDurabilityUnproven: wire.ErrorKind_ERROR_KIND_DURABILITY_UNPROVEN,
}
