package actor

import (
	"context"
	"errors"
	"io"
	"sync"

	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/cellscope"
	policyoutcome "github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
	"github.com/Cell-Objects/mitosis-go/go/internal/trace"
)

type Answer[T any] struct {
	Value    T
	Sampled  bool
	Write    option.Opt[uint64]
	Observed option.Opt[uint64]
	Epoch    uint64
	Body     BodyStream
	Socket   option.Opt[AcceptedSocket]
}

type AcceptedSocket struct {
	Cell         string
	ID           uint64
	Hibernatable bool
}

type BodyStream interface {
	Next(ctx context.Context) ([]byte, error)
	Close(reason CancelReason)
}

type GateError struct {
	Verdict error
	Handler error
}

func (e GateError) Error() string {
	if e.Handler != nil {
		return e.Verdict.Error() + ": " + e.Handler.Error()
	}
	return e.Verdict.Error()
}

func (e GateError) Unwrap() []error { return []error{e.Verdict, e.Handler} }

type stoppingKey struct{}

func WithStopping(ctx, stopping context.Context) context.Context {
	return context.WithValue(ctx, stoppingKey{}, stopping)
}

func Cut(ctx context.Context) error {
	stopping, ok := ctx.Value(stoppingKey{}).(context.Context)
	if !ok {
		return nil
	}
	if pin, ours := stopping.(*stopContext); ours {
		if reason := CancelReason(pin.cut.Load()); reason != 0 {
			return NotRunError{Stop: StopError{Reason: reason}}
		}
	}
	if stop := (StopError{}); errors.As(context.Cause(stopping), &stop) {
		return NotRunError{Stop: stop}
	}
	return nil
}

func UntilCut(ctx context.Context) (waiting context.Context, release func()) {
	stopping, ok := ctx.Value(stoppingKey{}).(context.Context)
	if !ok {
		return ctx, func() {}
	}
	waiting, cancel := context.WithCancelCause(stopping)
	follow := context.AfterFunc(ctx, func() { cancel(context.Cause(ctx)) })
	if ctx.Err() != nil {
		cancel(context.Cause(ctx))
	}
	return waiting, func() { follow(); cancel(nil) }
}

func RunLocal[T any](ctx context.Context, activity *Activity, handler func(context.Context) (Answer[T], error)) (Answer[T], error) {
	if stopping := activity.Stopping(); stopping.Err() != nil {
		if trace.Actor.On() {
			decide(ctx, "run_local.cut", trace.Cell(activity.cell), trace.CoreReq(activity.request), trace.Err(context.Cause(stopping)))
		}
		if stop := (StopError{}); errors.As(context.Cause(stopping), &stop) {
			return Answer[T]{}, NotRunError{Stop: stop}
		}
		return Answer[T]{}, context.Cause(stopping)
	}
	ctx, handler = traceHandler(WithStopping(ctx, activity.Stopping()), activity, handler)
	answer, failure := handler(ctx)
	gated := failure == nil || answer.Sampled
	if gated {
		activity.SetPhase(PhaseOutputGate, false, false)
		activity.gateStarted(answer.Write)
		verdict := activity.handle.GateOutput(ctx, activity.request, ResponseTicket(answer.Write, answer.Observed))
		activity.gateFinished(verdict == nil)
		if verdict != nil {
			if answer.Body != nil {
				answer.Body.Close(CancelStopping)
				answer.Body = nil
			}
			failure = GateError{Verdict: verdict, Handler: failure}
		}
	}
	if position, wrote := answer.Write.Get(); wrote && !gated {
		activity.handle.Saved(activity.cell, answer.Epoch, position)
	}
	return answer, failure
}

func (h *Handle) DispatchGate(ctx context.Context, cell string, ticket GateTicket) error {
	routed, err := h.GateRequest(ctx, cell)
	if err != nil {
		return err
	}
	if _, local := routed.Route.(core.RouteLocal); !local {
		return errFenced
	}
	activity := h.Activity(routed.Request, cell)
	defer activity.Finish()
	return h.GateOutput(ctx, routed.Request, ticket)
}

var ErrCallerAborted = errors.New("the caller aborted the call")

func ReasonOf(ctx context.Context) CancelReason {
	cause := context.Cause(ctx)
	if stop := (StopError{}); errors.As(cause, &stop) {
		return stop.Reason
	}
	switch {
	case cause == nil:
		return 0
	case errors.Is(cause, ErrCallerAborted):
		return CancelAborted
	}
	return CancelDisconnected
}

type Call struct {
	Cell         string
	Client       ClientRequestID
	DeliverAbort bool
	Upgrade      bool
	Origin       string
	Capacity     bool
}

type CallOutcome interface{ isCallOutcome() }

type CallUnstarted struct{ Err error }

type CallRefused struct{ Err error }

type CallLocal[T any] struct {
	Answer Answer[T]
	Err    error
}

type CallRefusedSocket struct {
	Err    error
	Socket AcceptedSocket
}

type CallRemote struct{ Route core.RouteRemote }

func (CallUnstarted) isCallOutcome()     {}
func (CallRefused) isCallOutcome()       {}
func (CallLocal[T]) isCallOutcome()      {}
func (CallRefusedSocket) isCallOutcome() {}
func (CallRemote) isCallOutcome()        {}

var ErrBadScope = errors.New("cell scope is malformed or exceeds the fleet storage limit")

var ErrSocketWithoutUpgrade = errors.New("TypeError: Worker tried to return a WebSocket in a response to a " +
	"request which did not contain the header \"Upgrade: websocket\".")

func Dispatch[T any](ctx context.Context, h *Handle, call Call, routed func(), handler func(context.Context) (Answer[T], error)) CallOutcome {
	if !cellscope.ValidCellScope(call.Cell) {
		return CallUnstarted{Err: ErrBadScope}
	}
	routing := ctx
	if call.DeliverAbort {
		routing = context.WithoutCancel(ctx)
	}
	route, err := h.route(routing, call.Cell, call.Capacity, nil)
	if err != nil {
		if routing.Err() != nil {
			return CallUnstarted{Err: err}
		}
		return CallRefused{Err: err}
	}
	if routed != nil {
		routed()
	}
	if remote, ok := route.Route.(core.RouteRemote); ok {
		return CallRemote{Route: remote}
	}
	origin := call.Origin
	if origin == "" {
		origin = "local"
	}
	activity := h.ActivityFor(route.Request, call.Cell, option.Some(call.Client), origin)
	streaming := false
	defer func() {
		if !streaming {
			activity.Finish()
		}
	}()
	accepted := option.None[AcceptedSocket]()
	answer, err := RunLocal(ctx, activity, func(ctx context.Context) (Answer[T], error) {
		answer, err := handler(ctx)
		accepted = answer.Socket
		socket, has := accepted.Get()
		if err != nil || !has {
			return answer, err
		}
		kind := core.WebSocketKindRegular
		if socket.Hibernatable {
			kind = core.WebSocketKindHibernatable
		}
		err = ErrSocketWithoutUpgrade
		if call.Upgrade {
			err = h.WebSocketOpened(ctx, socket.Cell, socket.ID, kind)
		}
		answer.Sampled = false
		return answer, err
	})
	if err != nil {
		if answer.Body != nil {
			answer.Body.Close(CancelStopping)
		}
		if socket, ok := accepted.Get(); ok {
			return CallRefusedSocket{Err: err, Socket: socket}
		}
		return CallLocal[T]{Err: err}
	}
	activity.SetPhase(PhaseResponseBody, true, answer.Body != nil)
	if answer.Body != nil {
		streaming = true
		answer.Body = HoldBody(answer.Body, activity, nil)
	}
	return CallLocal[T]{Answer: answer}
}

type heldBody struct {
	stream   BodyStream
	activity *Activity
	onEnd    func()
	once     sync.Once
}

func HoldBody(stream BodyStream, activity *Activity, onEnd func()) BodyStream {
	return &heldBody{stream: stream, activity: activity, onEnd: onEnd}
}

func (b *heldBody) Next(ctx context.Context) ([]byte, error) {
	stopping := b.activity.Stopping()
	if stopping.Err() != nil {
		return nil, b.cut(context.Cause(stopping))
	}
	reading, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	defer context.AfterFunc(stopping, func() { cancel(context.Cause(stopping)) })()
	chunk, err := b.stream.Next(reading)
	switch {
	case err == nil:
		return chunk, nil
	case policyoutcome.Ended(err):
		b.end(b.onEnd)
		return chunk, io.EOF
	case stopping.Err() != nil:
		return nil, b.cut(context.Cause(stopping))
	}
	if ctx.Err() == nil {
		b.end(nil)
	}
	return nil, err
}

func (b *heldBody) cut(cause error) error {
	if stop := (StopError{}); errors.As(cause, &stop) {
		b.Close(stop.Reason)
		return stop
	}
	return io.ErrClosedPipe
}

func (b *heldBody) end(then func()) {
	b.once.Do(func() {
		if then != nil {
			then()
		}
		b.activity.Finish()
	})
}

func (b *heldBody) Close(reason CancelReason) {
	b.once.Do(func() {
		b.stream.Close(reason)
		b.activity.Finish()
	})
}
