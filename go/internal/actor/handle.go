package actor

import (
	"context"
	"errors"
	"log/slog"
	"math"
	"strconv"
	"sync"
	"sync/atomic"

	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
	policyoutcome "github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
	"github.com/Cell-Objects/mitosis-go/go/internal/services/wake"
	"github.com/Cell-Objects/mitosis-go/go/internal/trace"
)

type RouteError struct{ Kind core.RequestError }

func (e RouteError) Error() string { return "route failed: " + e.Kind.String() }

var errFenced = RouteError{Kind: core.RequestErrorNodeFenced}

type Handle struct {
	mail *mailbox
	opts Options

	draining atomic.Bool
	public   atomic.Int64
}

func newHandle(actor *Actor, mail *mailbox) *Handle { return &Handle{mail: mail, opts: actor.opts} }

func wait[T any](ctx context.Context, h *Handle, w *Waiter[T]) (T, error) {
	var why error
	select {
	case value := <-w.answer:
		return value, nil
	case <-ctx.Done():
		why = context.Cause(ctx)
	case <-h.mail.stopped:
		why = ErrStopped
	}
	if !w.Abandon() {
		return <-w.answer, nil
	}
	var zero T
	return zero, why
}

func ask[T any](ctx context.Context, h *Handle, message func(Reply[T]) Message) (T, error) {
	if err := h.mail.unstarted(); err != nil {
		var zero T
		return zero, err
	}
	reply, waiter := NewReply[T]()
	if err := h.mail.post(message(reply)); err != nil {
		var zero T
		return zero, err
	}
	return wait(ctx, h, waiter)
}

func (h *Handle) Request(ctx context.Context, cell string) (Routed, error) {
	return h.route(ctx, cell, false, nil)
}

func (h *Handle) GateRequest(ctx context.Context, cell string) (Routed, error) {
	return h.route(ctx, cell, false, WorkOutputGate{})
}

func (h *Handle) CapacityRequest(ctx context.Context, cell string) (Routed, error) {
	return h.route(ctx, cell, true, nil)
}

func (h *Handle) WebSocketRequest(ctx context.Context, cell string, websocket uint64) (Routed, error) {
	return h.route(ctx, cell, false, WorkWebSocket{Websocket: websocket})
}

func (h *Handle) route(ctx context.Context, cell string, capacity bool, work ResidentWork) (routed Routed, err error) {
	if ctx.Err() != nil {
		return Routed{}, context.Cause(ctx)
	}
	request := h.opts.IDs.NextRequest()
	if trace.Actor.On() {
		var span *trace.Span
		ctx, span = begin(ctx, "route", trace.Cell(cell), trace.ReqID(request), slog.Bool("capacity", capacity), slog.Any("work", work))
		defer func() {
			span.End(slog.String("route", traceTypeName(routed.Route)), slog.Any("to", routed.Route), trace.Err(err), trace.Outcome(outcome(err)))
		}()
	}
	result, err := ask(ctx, h, func(reply Reply[RouteResult]) Message {
		return MsgRequest{Request: request, Cell: cell, CapacityHandoff: capacity, ResidentWork: work, Reply: reply}
	})
	switch {
	case errors.Is(err, ErrStopped):
		return Routed{}, errFenced
	case errors.Is(err, ErrNotStarted):
		return Routed{}, err
	case err != nil || ctx.Err() != nil:
		h.CancelRoute(request)
		return Routed{}, context.Cause(ctx)
	}
	routed, ok := result.Get()
	if !ok {
		return Routed{}, RouteError{Kind: result.Err}
	}
	return routed, nil
}

func (h *Handle) CancelRoute(request uint64) { _ = h.mail.post(MsgCancelRoute{Request: request}) }

func (h *Handle) AcceptHandoff(ctx context.Context, cell string, releasedEpoch uint64) (attempt HandoffAttempt, err error) {
	request := h.opts.IDs.NextRequest()
	if trace.Actor.On() {
		var span *trace.Span
		ctx, span = begin(ctx, "accept_handoff", trace.Cell(cell), trace.ReqID(request), slog.Uint64("released_epoch", releasedEpoch))
		defer func() { span.End(trace.Out(attempt), trace.Err(err), trace.Outcome(outcome(err))) }()
	}
	if err := h.mail.unstarted(); err != nil {
		return nil, err
	}
	routeReply, route := NewReply[RouteResult]()
	acceptReply, accept := NewReply[core.AdoptedCell]()
	if h.mail.post(MsgRequest{
		Request: request, Cell: cell, CapacityHandoff: true, Reply: routeReply,
		HandoffAccept: option.Some(HandoffAccept{ReleasedEpoch: releasedEpoch, Reply: acceptReply}),
	}) != nil {
		return nil, errFenced
	}
	defer h.CancelRoute(request)
	routed := func(result RouteResult) (HandoffAttempt, error) {
		return h.handoffRoute(ctx, cell, releasedEpoch, result)
	}
	select {
	case result := <-route.answer:
		return routed(result)
	case owner := <-accept.answer:
		select {
		case result := <-route.answer:
			return routed(result)
		default:
			return HandoffAccepted{Owner: owner}, nil
		}
	case <-ctx.Done():
		return nil, context.Cause(ctx)
	case <-h.mail.stopped:
		return nil, errFenced
	}
}

func (h *Handle) handoffRoute(ctx context.Context, cell string, releasedEpoch uint64, result RouteResult) (HandoffAttempt, error) {
	routed, ok := result.Get()
	if !ok {
		return nil, RouteError{Kind: result.Err}
	}
	remote, isRemote := routed.Route.(core.RouteRemote)
	if isRemote {
		return HandoffCurrentOwner{Owner: core.AdoptedCell{
			Node: remote.Node, Addr: remote.Addr, Epoch: remote.Epoch, PeerProtocol: remote.PeerProtocol,
		}}, nil
	}
	h.Activity(routed.Request, cell).Finish()
	epoch, err := policyoutcome.Optional(h.ResidentEpoch(ctx, cell))
	if err != nil || epoch.Value <= releasedEpoch {
		return nil, RouteError{Kind: core.RequestErrorAcquireFailed}
	}
	return HandoffAccepted{Owner: core.AdoptedCell{
		Node: h.opts.Node, Addr: h.opts.Lease.Addr, Epoch: epoch.Value, PeerProtocol: h.opts.Lease.PeerProtocol,
	}}, nil
}

func (h *Handle) GateOutput(ctx context.Context, request uint64, ticket GateTicket) error {
	result, err := ask(ctx, h, func(reply Reply[GateResult]) Message {
		return MsgOutput{Request: request, Ticket: ticket, Reply: reply}
	})
	switch {
	case errors.Is(err, ErrStopped):
		return errFenced
	case err != nil:
		return err
	case result.IsErr():
		return RouteError{Kind: result.Err}
	}
	return nil
}

func (h *Handle) WsOutput(request uint64, cell string, frames Frames, write, observed option.Opt[uint64]) error {
	_, err := ask(context.Background(), h, func(reply Reply[option.Unit]) Message {
		return MsgWsOutput{Request: request, Cell: cell, Frames: frames, WritePosition: write, Observed: observed, Reply: reply}
	})
	if err != nil {
		frames.Refuse()
	}
	return err
}

type ErrOutboundRefused struct{ PerCell, Pins uint }

func (e ErrOutboundRefused) Error() string {
	return "outbound connection refused: the cell is leaving this node, or a cell may hold at most " +
		strconv.FormatUint(uint64(e.PerCell), 10) + " and this node may keep at most " + strconv.FormatUint(uint64(e.Pins), 10) +
		" cells in memory with them"
}

type ErrSocketRefused struct{}

func (ErrSocketRefused) Error() string {
	return "WebSocket refused: its object does not run on this node"
}

func (h *Handle) WebSocketOpened(ctx context.Context, cell string, websocket uint64, kind core.WebSocketKind) error {
	held, err := ask(ctx, h, func(reply Reply[bool]) Message {
		return MsgWebSocketOpened{Cell: cell, Websocket: websocket, Kind: kind, Reply: reply}
	})
	if err != nil {
		if !errors.Is(err, ErrStopped) {
			h.WebSocketClosed(cell, websocket)
		}
		return err
	}
	switch {
	case held:
	case kind == core.WebSocketKindOutbound:
		return ErrOutboundRefused{PerCell: h.opts.Config.MaxOutboundWebsockets, Pins: h.opts.Config.OutboundPins()}
	default:
		return ErrSocketRefused{}
	}
	return nil
}

func (h *Handle) WebSocketClosed(cell string, websocket uint64) {
	_ = h.mail.post(MsgWebSocketClosed{Cell: cell, Websocket: websocket})
}

func (h *Handle) Evict(ctx context.Context, cell string) (success core.EvictSuccess, err error) {
	if trace.Actor.On() {
		var span *trace.Span
		ctx, span = begin(ctx, "evict", trace.Cell(cell))
		defer func() { span.End(trace.Out(success), trace.Err(err), trace.Outcome(outcome(err))) }()
	}
	if err := h.mail.unstarted(); err != nil {
		return 0, err
	}
	reply, waiter := NewReply[EvictResult]()
	if h.mail.post(MsgEvict{Cell: cell, Reply: reply}) != nil {
		return 0, core.EvictErrorFailed{Failure: core.EvictFailureActorUnavailable}
	}
	result, err := wait(ctx, h, waiter)
	switch {
	case errors.Is(err, ErrStopped):
		return 0, core.EvictErrorFailed{Failure: core.EvictFailureReplyLost}
	case err != nil:
		return 0, err
	case result.IsErr():
		return 0, result.Err
	}
	return result.Value, nil
}

func (h *Handle) InvalidateRemote(ctx context.Context, cell, node string, epoch uint64) {
	_, _ = ask(ctx, h, func(reply Reply[option.Unit]) Message {
		return MsgInvalidateRemote{Cell: cell, Node: node, Epoch: epoch, Reply: reply}
	})
}

func (h *Handle) Snapshot(ctx context.Context) (Snapshot, error) {
	return ask(ctx, h, func(reply Reply[Snapshot]) Message { return MsgSnapshot{Reply: reply} })
}

func (h *Handle) DrainPins() *DrainPins { return h.opts.DrainPins }

func (h *Handle) DrainStatus(ctx context.Context) (DrainStatus, error) {
	status, err := ask(ctx, h, func(reply Reply[DrainStatus]) Message { return MsgDrained{Reply: reply} })
	if errors.Is(err, ErrStopped) {
		return DrainStatus{}, nil
	}
	return status, err
}

func (h *Handle) Healthy(ctx context.Context) bool {
	ok, err := ask(ctx, h, func(reply Reply[bool]) Message { return MsgHealth{Reply: reply} })
	return ok && err == nil
}

func (h *Handle) Presence(ctx context.Context) (core.PresenceSnapshot, error) {
	return ask(ctx, h, func(reply Reply[core.PresenceSnapshot]) Message { return MsgPresence{Reply: reply} })
}

func (h *Handle) ResidentEpoch(ctx context.Context, cell string) policyoutcome.Read[uint64] {
	return policyoutcome.FromOptional[uint64](ask(ctx, h, func(reply Reply[option.Opt[uint64]]) Message { return MsgResidentEpoch{Cell: cell, Reply: reply} }))
}

func (h *Handle) Tell(message Message) error { return h.mail.post(message) }

func (h *Handle) GuardStart() { h.mail.guarded.Store(true) }

func (h *Handle) TryTell(message Message) bool { return h.mail.tryPost(message) }

func (h *Handle) Saved(cell string, epoch, position uint64) {
	if h.Tell(MsgSaved{Cell: cell, Epoch: epoch, Position: position}) != nil {
		return
	}
}

const NeverProven uint64 = math.MaxUint64

func (h *Handle) RunOver(cell string, epoch uint64) { h.Saved(cell, epoch, NeverProven) }

func (h *Handle) ReportAlarm(cell string, under func(report func(alarm wake.AlarmSnapshot, covered bool))) error {
	return h.postUnder(func(put func(Message)) {
		under(func(alarm wake.AlarmSnapshot, covered bool) {
			put(MsgAlarmObserved{Cell: cell, Alarm: alarm, Covered: covered})
		})
	})
}

func (h *Handle) postUnder(fn func(put func(Message))) error {
	if err := h.mail.reserve(); err != nil {
		return err
	}
	posted := false
	fn(func(message Message) {
		if !posted {
			posted = true
			h.mail.put(message)
		}
	})
	if !posted {
		<-h.mail.slots
	}
	return nil
}

func (h *Handle) BeginDraining() { h.draining.Store(true) }

func (h *Handle) Draining() bool { return h.draining.Load() }

func (h *Handle) PublicInFlight() int { return int(h.public.Load()) }

func (h *Handle) AdmitPublic() (done func(), ok bool) {
	if h.draining.Load() {
		return nil, false
	}
	h.public.Add(1)
	done = sync.OnceFunc(func() { h.public.Add(-1) })
	if h.draining.Load() {
		done()
		return nil, false
	}
	return done, true
}

type Activity struct {
	handle   *Handle
	request  uint64
	cell     string
	stopping context.Context
	finish   func()
}

func (h *Handle) Activity(request uint64, cell string) *Activity {
	return h.ActivityFor(request, cell, option.None[ClientRequestID](), "local")
}

func (h *Handle) ActivityFor(request uint64, cell string, client option.Opt[ClientRequestID], origin string) *Activity {
	activity := &Activity{handle: h, request: request, cell: cell, stopping: h.opts.DrainPins.Pin(request, client, origin)}
	activity.finish = sync.OnceFunc(func() {
		h.opts.DrainPins.Unpin(request)
		_ = h.postUnder(func(put func(Message)) {
			report := func(alarm wake.AlarmSnapshot, covered bool) {
				put(MsgActivityFinished{Request: request, Cell: cell, Alarm: alarm, AlarmCovered: covered})
			}
			h.opts.Alarms.WithAlarm(cell, report)
		})
	})
	return activity
}

func (a *Activity) Request() uint64 { return a.request }

func (a *Activity) Stopping() context.Context { return a.stopping }

func (a *Activity) SetPhase(phase string, headersSent, bodyActive bool) {
	a.handle.opts.DrainPins.change(a.request, func(pin *drainPin) {
		pin.phase, pin.headersSent, pin.bodyActive = phase, headersSent, bodyActive
	})
}

func (a *Activity) gateStarted(position option.Opt[uint64]) {
	if position.IsSome() {
		a.handle.opts.DrainPins.change(a.request, func(pin *drainPin) { pin.position, pin.gate = position, "pending" })
	}
}

func (a *Activity) gateFinished(proven bool) {
	a.handle.opts.DrainPins.change(a.request, func(pin *drainPin) {
		pin.gate = "failed"
		if proven {
			pin.gate = "proven"
		}
	})
}

func (a *Activity) Finish() { a.finish() }
