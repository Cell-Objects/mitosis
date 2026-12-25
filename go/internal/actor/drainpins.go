package actor

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/arith"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
)

type DrainPins struct {
	clock    Clock
	mu       sync.Mutex
	pins     map[uint64]*drainPin
	byClient map[ClientRequestID]uint64
}

const (
	PhaseHandler      = "handler"
	PhaseOutputGate   = "output_gate"
	PhaseResponseBody = "response_body"
)

type drainPin struct {
	client        option.Opt[ClientRequestID]
	origin        string
	startedMonoMs uint64
	phase         string
	headersSent   bool
	bodyActive    bool
	position      option.Opt[uint64]
	gate          string
	cancelled     CancelReason
	stopping      *stopContext
	cancel        context.CancelCauseFunc
}

type stopContext struct {
	context.Context
	cut atomic.Uint32
}

type StopError struct{ Reason CancelReason }

func (e StopError) Error() string { return "the cell stopped this request: " + e.Reason.String() }

type NotRunError struct{ Stop StopError }

func (e NotRunError) Error() string { return "the cell stopped this request before its handler ran" }
func (e NotRunError) Unwrap() error { return e.Stop }

func NewDrainPins(clock Clock) *DrainPins {
	return &DrainPins{clock: clock, pins: map[uint64]*drainPin{}, byClient: map[ClientRequestID]uint64{}}
}

func (p *DrainPins) Pin(request uint64, client option.Opt[ClientRequestID], origin string) context.Context {
	p.mu.Lock()
	defer p.mu.Unlock()
	pin := p.pins[request]
	if pin == nil {
		pin = p.newPinLocked(request)
	}
	pin.client, pin.origin = client, origin
	if id, ok := client.Get(); ok {
		p.byClient[id] = request
	}
	return pin.stopping
}

func (p *DrainPins) Reserve(request uint64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.pins[request] == nil {
		p.newPinLocked(request).origin = "routed"
	}
}

func (p *DrainPins) newPinLocked(request uint64) *drainPin {
	stopping, cancel := context.WithCancelCause(context.Background())
	pin := &drainPin{
		startedMonoMs: p.clock.MonoMs(), phase: PhaseHandler, gate: "not_applicable",
		stopping: &stopContext{Context: stopping}, cancel: cancel,
	}
	p.pins[request] = pin
	return pin
}

func (p *DrainPins) change(request uint64, fn func(*drainPin)) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if pin := p.pins[request]; pin != nil {
		fn(pin)
	}
}

func (p *DrainPins) CancelRequest(client ClientRequestID, reason CancelReason) (phase string, found bool) {
	p.mu.Lock()
	request, ok := p.byClient[client]
	p.mu.Unlock()
	if !ok {
		return "", false
	}
	p.change(request, func(pin *drainPin) { phase, found = pin.phase, true })
	p.cancelCore(request, reason)
	return phase, found
}

func (p *DrainPins) Cut(requests []uint64, reason CancelReason) (running []ClientRequestID, pinned int) {
	p.Mark(requests, reason)
	for _, request := range requests {
		id, found := p.cancelCore(request, reason)
		if found {
			pinned++
		}
		if found && id.IsSome() {
			running = append(running, id.Value)
		}
	}
	return running, pinned
}

func (p *DrainPins) Mark(requests []uint64, reason CancelReason) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, request := range requests {
		if pin := p.pins[request]; pin != nil {
			pin.stopping.cut.CompareAndSwap(0, uint32(reason))
		}
	}
}

func (p *DrainPins) cancelCore(request uint64, reason CancelReason) (client option.Opt[ClientRequestID], found bool) {
	p.change(request, func(pin *drainPin) {
		client, found = pin.client, true
		pin.cancelled = reason
		pin.stopping.cut.CompareAndSwap(0, uint32(reason))
		pin.cancel(StopError{Reason: reason})
	})
	return client, found
}

func (p *DrainPins) Unpin(request uint64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	pin := p.pins[request]
	if pin == nil {
		return
	}
	delete(p.pins, request)
	pin.cancel(context.Canceled)
	if id, ok := pin.client.Get(); ok && p.byClient[id] == request {
		delete(p.byClient, id)
	}
}

func (p *DrainPins) Len() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.pins)
}

type DrainPinView struct {
	Cell                   string  `json:"cell"`
	CoreRequestID          *uint64 `json:"coreRequestId"`
	RequestID              *string `json:"requestId"`
	Origin                 string  `json:"origin"`
	AgeMs                  uint64  `json:"ageMs"`
	Phase                  string  `json:"phase"`
	ResponseHeadersSent    bool    `json:"responseHeadersSent"`
	ResponseBodyActive     bool    `json:"responseBodyActive"`
	DurableTxid            *uint64 `json:"durableTxid"`
	OutputGateResult       string  `json:"outputGateResult"`
	AckPoint               string  `json:"ackPoint"`
	ActiveRequestCount     uint    `json:"activeRequestCount"`
	OutputGateCount        uint    `json:"outputGateCount"`
	CancellationState      string  `json:"cancellationState"`
	RegularWebsocketCount  uint    `json:"regularWebsocketCount"`
	OutboundWebsocketCount uint    `json:"outboundWebsocketCount"`
}

func (p *DrainPins) View(pins []core.DrainPin) []DrainPinView {
	p.mu.Lock()
	defer p.mu.Unlock()
	views := make([]DrainPinView, 0, len(pins))
	for _, pin := range pins {
		view := DrainPinView{
			Cell: pin.Cell, CoreRequestID: pointer(pin.Request),
			Origin: "unknown", Phase: "unknown", OutputGateResult: "unknown", AckPoint: "unknown", CancellationState: "unknown",
			ActiveRequestCount: pin.ActiveRequestCount, OutputGateCount: pin.OutputGateCount,
			RegularWebsocketCount: pin.RegularWebsocketCount, OutboundWebsocketCount: pin.OutboundWebsocketCount,
		}
		if known := p.pins[pin.Request.Value]; pin.Request.IsSome() && known != nil {
			if id, ok := known.client.Get(); ok {
				text := fmt.Sprintf("%032x", uint64(id))
				view.RequestID = &text
			}
			view.Origin = known.origin
			view.AgeMs = arith.SatSubU64(p.clock.MonoMs(), known.startedMonoMs)
			view.Phase = known.phase
			view.ResponseHeadersSent, view.ResponseBodyActive = known.headersSent, known.bodyActive
			view.DurableTxid = pointer(known.position)
			view.OutputGateResult = known.gate
			view.AckPoint = "not_acknowledged"
			if known.headersSent {
				view.AckPoint = "response_headers_sent"
			}
			view.CancellationState = "not_cancelled"
			if known.cancelled != 0 {
				view.CancellationState = known.cancelled.String()
			}
		}
		views = append(views, view)
	}
	return views
}

func pointer[T any](value option.Opt[T]) *T {
	if !value.Ok {
		return nil
	}
	return &value.Value
}
