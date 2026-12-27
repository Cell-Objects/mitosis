package cellhost

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"

	"github.com/Cell-Objects/mitosis-go/go/internal/actor"
	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
	"github.com/Cell-Objects/mitosis-go/go/internal/engine/conn"
	"github.com/Cell-Objects/mitosis-go/go/internal/engine/lifecycle"
	"github.com/Cell-Objects/mitosis-go/go/internal/engine/registry"
	"github.com/Cell-Objects/mitosis-go/go/internal/engine/wire"
	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
)

type Kind int32

const (
	KindPageRunRequest Kind = 37
	KindHoldOutput     Kind = 70
	KindFetch          Kind = 71
	KindDoCall         Kind = 72
	KindSvcCall        Kind = 73
	KindSvcRpc         Kind = 74
	KindAssetCall      Kind = 75
	KindQueueDispatch  Kind = 76
	KindR2             Kind = 77
	KindKvBlob         Kind = 78
	KindTcp            Kind = 79
	KindContainer      Kind = 80
	KindFacet          Kind = 81
	KindWsConnect      Kind = 82
)

const (
	KindCancelEgress      Kind = 83
	KindAnswered          Kind = 90
	KindRetired           Kind = 91
	KindTurnReport        Kind = 92
	KindAlarmMoved        Kind = 93
	KindArmWake           Kind = 94
	KindWsOut             Kind = 95
	KindWsInStarted       Kind = 96
	KindCaptureDone       Kind = 97
	KindGenerationDrained Kind = 98
	KindEngineMem         Kind = 99
)

type RequestHandler interface {
	Serve(ctx context.Context, r *Request)
}

type RequestFunc func(ctx context.Context, r *Request)

func (f RequestFunc) Serve(ctx context.Context, r *Request) { f(ctx, r) }

type EventHandler func(ctx context.Context, e *Event)

type Unchecked struct{}

type route struct {
	request   RequestHandler
	event     EventHandler
	unchecked bool
}

func isRequest(kind Kind) bool {
	return kind == KindPageRunRequest || kind >= KindHoldOutput && kind <= KindWsConnect
}

func (h *Host) HandleRequests(kind Kind, handler RequestHandler, options ...Unchecked) {
	if !isRequest(kind) {
		panic(fmt.Sprintf("cellhost: kind %d is not a request", kind))
	}
	h.register(kind, route{request: handler, unchecked: len(options) > 0})
}

func (h *Host) HandleEvents(kind Kind, handler EventHandler, options ...Unchecked) {
	switch {
	case isRequest(kind):
		panic(fmt.Sprintf("cellhost: kind %d is a request", kind))
	case kind == KindAlarmMoved, kind == KindArmWake, kind == KindCancelEgress, kind == KindTurnReport:
		panic(fmt.Sprintf("cellhost: kind %d is the Host's own", kind))
	}
	h.register(kind, route{event: handler, unchecked: len(options) > 0})
}

func (h *Host) Unserved() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	var names []string
	for number, kind := range registry.FromEngine {
		_, routed := h.routes[Kind(number)]
		if routed != (kind.Use == registry.Served) {
			names = append(names, kind.Name)
		}
	}
	slices.Sort(names)
	return names
}

func (h *Host) register(kind Kind, r route) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if _, taken := h.routes[kind]; taken {
		panic(fmt.Sprintf("cellhost: kind %d has a handler", kind))
	}
	h.routes[kind] = r
}

type Event struct {
	Node    *conn.Node
	Message *wire.FromEngine
}

type Request struct {
	App     string
	Node    *conn.Node
	Message *wire.FromEngine

	host       *Host
	cell       *cell
	caller     *request
	generation uint64
	script     string
	request    *conn.Request[*wire.FromEngine]
}

func (r *Request) Generation() uint64 { return r.generation }

func (r *Request) Script() string { return r.script }

func (r *Request) VisitorHost() string {
	if r.caller == nil {
		return ""
	}
	return r.caller.chain.Visitor
}

func (r *Request) Cell() string { return r.Message.GetCell() }

func (r *Request) Epoch() uint64 { return r.Message.GetEpoch() }

func (r *Request) ReqID() uint64 { return r.Message.GetReqId() }

func (r *Request) CellGone() <-chan struct{} {
	if r.cell == nil {
		return nil
	}
	return r.cell.gone
}

func (r *Request) CallerLeft() bool {
	r.host.mu.Lock()
	defer r.host.mu.Unlock()
	return r.caller != nil && r.caller.leaving
}

func (r *Request) Owner() conn.Owner {
	return conn.Owner{Cell: r.Cell(), Epoch: r.Epoch(), ReqID: r.ReqID()}
}

var ErrAnswered = conn.ErrAnswered

func (r *Request) Reply(m *wire.ToEngine, uploads ...*conn.Upload) error {
	return r.request.Reply(m, uploads...)
}

func (r *Request) GiveSocket(id uint64, cell string) {
	r.host.mu.Lock()
	defer r.host.mu.Unlock()
	if g := r.host.given[r.ReqID()]; g != nil && r.host.requests[r.ReqID()] != nil {
		if g.sockets == nil {
			g.sockets = map[uint64]string{}
		}
		g.sockets[id] = cell
	}
}

func (r *Request) Given(id uint64, cell string) bool {
	r.host.mu.Lock()
	defer r.host.mu.Unlock()
	return r.host.requests[r.ReqID()] != nil && r.host.givenLocked(r.ReqID(), id, cell)
}

func (r *Request) Own(what string, release func(cause error)) *lifecycle.Owned {
	return r.request.Own(what, release)
}

func (r *Request) Refuse(kind wire.ErrorKind, text string) error { return r.request.Refuse(kind, text) }

func (r *Request) Ticket(t *wire.Ticket) (actor.GateTicket, error) {
	if r.cell == nil {
		return actor.GateTicket{}, errors.New("a ticket needs a cell, and the request has none")
	}
	return r.host.ticket(r.cell, t)
}

func (h *Host) ticket(c *cell, t *wire.Ticket) (actor.GateTicket, error) {
	var ticket actor.GateTicket
	channel, ok := channelOf(t.GetChannel())
	if t == nil || !ok {
		return ticket, errors.New("the ticket names no channel")
	}
	if epoch := t.SampledEpoch; epoch != nil {
		if *epoch > c.epoch {
			return ticket, errors.New("the ticket was sampled at an epoch the cell has not reached")
		}
		ticket.Epoch = option.Some(*epoch)
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	switch {
	case h.cells[c.name] != c:
		return ticket, fmt.Errorf("%w: %s", ErrNotResident, c.name)
	case !c.tickets.admit(t.GetId()):
		return ticket, fmt.Errorf("ticket %d was used before, or is none", t.GetId())
	}
	ticket.Channel = channel
	ticket.Position, ticket.Observed = positionsOf(t.GetPositions())
	return ticket, nil
}

func positionsOf(p *wire.GatePositions) (write, observed option.Opt[uint64]) {
	if p == nil {
		return write, observed
	}
	return maybe(p.Write), maybe(p.Observed)
}

func maybe(value *uint64) option.Opt[uint64] {
	if value == nil {
		return option.None[uint64]()
	}
	return option.Some(*value)
}

func channelOf(c wire.Channel) (core.Channel, bool) {
	switch c {
	case wire.Channel_CHANNEL_RESPONSE:
		return core.ChannelResponse, true
	case wire.Channel_CHANNEL_FETCH:
		return core.ChannelFetch, true
	case wire.Channel_CHANNEL_WS_HIBERNATABLE:
		return core.ChannelWsHibernatable, true
	case wire.Channel_CHANNEL_WS_SELF:
		return core.ChannelWsSelf, true
	case wire.Channel_CHANNEL_SERVICE:
		return core.ChannelService, true
	case wire.Channel_CHANNEL_CELL_RPC:
		return core.ChannelCellRpc, true
	case wire.Channel_CHANNEL_R2:
		return core.ChannelR2, true
	case wire.Channel_CHANNEL_TCP:
		return core.ChannelTcp, true
	case wire.Channel_CHANNEL_QUEUE:
		return core.ChannelQueue, true
	case wire.Channel_CHANNEL_SYNC:
		return core.ChannelSync, true
	case wire.Channel_CHANNEL_UNSPECIFIED:
		return 0, false
	}
	return 0, false
}

func (h *Host) Handle(ctx context.Context, node *conn.Node, log *slog.Logger, m *wire.FromEngine) {
	kind := kindOf(m)
	switch kind {
	case KindAlarmMoved:
		h.alarmMoved(node, m)
		return
	case KindArmWake:
		h.armWake(node, m)
		return
	case KindTurnReport:
		h.turnReport(node, m)
		return
	case KindCancelEgress:
		return
	case KindPageRunRequest, KindHoldOutput, KindFetch, KindDoCall, KindSvcCall, KindSvcRpc, KindAssetCall,
		KindQueueDispatch, KindR2, KindKvBlob, KindFacet, KindTcp, KindContainer, KindWsConnect, KindAnswered, KindRetired,
		KindWsOut, KindWsInStarted, KindCaptureDone, KindGenerationDrained, KindEngineMem, KindWsState,
		KindWsAutoResponse, KindWsTaken:
	}
	h.mu.Lock()
	route := h.routes[kind]
	_, fault := h.check(node, m, false, route.unchecked)
	h.mu.Unlock()
	switch {
	case fault != nil:
		h.dropped.Add(1)
		traceRefused(m, fault)
		h.logOf(log).Warn("dropped an engine event that names what the engine does not hold", "event", "cellhost_event_dropped",
			"kind", int32(kind), "claimed", m.GetCell(), "epoch", m.GetEpoch(), "req_id", m.GetReqId(), "reason", fault.GetMessage())
	case route.event != nil:
		route.event(ctx, &Event{Node: node, Message: m})
	case kind != KindRetired:
		h.dropped.Add(1)
	}
}

func (h *Host) logOf(engine *slog.Logger) *slog.Logger {
	if engine == nil {
		return h.log
	}
	return engine
}

func (h *Host) turnReport(node *conn.Node, m *wire.FromEngine) {
	h.mu.Lock()
	c, fault := h.check(node, m, false, false)
	h.mu.Unlock()
	if fault != nil {
		h.dropped.Add(1)
		traceRefused(m, fault)
		return
	}
	for _, ticket := range m.GetTurnReport().GetTickets() {
		h.saved(c, ticket.GetPositions(), "turn")
	}
}

func (h *Host) saved(c *cell, positions *wire.GatePositions, source string) {
	if positions == nil || positions.Write == nil {
		return
	}
	traceSaved(c, positions.GetWrite(), source)
	if h.opts.Saved != nil {
		h.opts.Saved(c.name, c.epoch, positions.GetWrite())
	}
}

func (h *Host) Serve(ctx context.Context, node *conn.Node, log *slog.Logger, r *conn.Request[*wire.FromEngine]) func() {
	m := r.Message
	kind := kindOf(m)
	h.mu.Lock()
	route, routed := h.routes[kind]
	c, fault := h.check(node, m, true, route.unchecked)
	caller := h.requests[m.GetReqId()]
	var call WorkerCall
	if fault == nil && !route.unchecked {
		if c != nil {
			call = WorkerCall{App: c.app, Generation: c.placement.Generation}
		} else if caller != nil {
			call = caller.call
		}
	}
	h.mu.Unlock()
	if fault == nil && (!routed || route.request == nil) {
		fault = &wire.Error{Kind: wire.ErrorKind_ERROR_KIND_UNSUPPORTED, Message: "this node does not serve the request"}
	}
	if fault != nil {
		h.refused.Add(1)
		traceRefused(m, fault)
		level := slog.LevelWarn
		if fault.GetKind() == wire.ErrorKind_ERROR_KIND_UNSUPPORTED && registry.FromEngine[registry.Number(kind)].Use == registry.Refused {
			level = slog.LevelDebug
		}
		h.logOf(log).Log(ctx, level, "refused an engine request", "event", "cellhost_request_refused", "kind", int32(kind),
			"claimed", m.GetCell(), "epoch", m.GetEpoch(), "req_id", m.GetReqId(), logline.ErrorText(fault.GetKind().String()), "reason", fault.GetMessage())
		return func() { _ = r.Refuse(fault.GetKind(), fault.GetMessage()) }
	}
	h.work.Add(1)
	return func() {
		defer h.work.Done()
		if caller != nil {
			ctx = WithChain(ctx, caller.chain)
		}
		route.request.Serve(ctx, &Request{
			App: call.App, Node: node, Message: m, host: h, cell: c, caller: caller, generation: call.Generation, script: call.Script, request: r,
		})
	}
}

func (h *Host) check(node *conn.Node, m *wire.FromEngine, request, unchecked bool) (*cell, *wire.Error) {
	if unchecked {
		return h.cells[m.GetCell()], nil
	}
	fault := func(kind wire.ErrorKind, text string) (*cell, *wire.Error) {
		return nil, &wire.Error{Kind: kind, Message: text}
	}
	var c *cell
	if name := m.GetCell(); name != "" {
		c = h.cells[name]
		switch {
		case c == nil || c.node != node:
			return fault(wire.ErrorKind_ERROR_KIND_NOT_FOUND, "the cell does not run on this engine")
		case c.epoch != m.GetEpoch():
			return fault(wire.ErrorKind_ERROR_KIND_STALE_EPOCH, "the cell runs at another epoch")
		}
	} else if m.GetEpoch() != 0 {
		return fault(wire.ErrorKind_ERROR_KIND_INVALID_ARGUMENT, "an epoch without a cell")
	}
	id := m.GetReqId()
	if id == 0 {
		ofCell := c != nil && registry.FromEngine[registry.Number(kindOf(m))].Owner == registry.OfCell
		if request && !ofCell {
			return fault(wire.ErrorKind_ERROR_KIND_INVALID_ARGUMENT, "the request names no running request")
		}
		return c, nil
	}
	if r := h.requests[id]; r == nil || r.node != node || r.cell != c {
		return fault(wire.ErrorKind_ERROR_KIND_NOT_FOUND, "the engine runs no such request here")
	}
	return c, nil
}

func kindOf(m *wire.FromEngine) Kind {
	if m == nil {
		return 0
	}
	message := m.ProtoReflect()
	if field := message.WhichOneof(message.Descriptor().Oneofs().ByName("msg")); field != nil {
		return Kind(field.Number())
	}
	return 0
}
