package host

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/Cell-Objects/mitosis-go/go/internal/cellhost"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
	"github.com/Cell-Objects/mitosis-go/go/internal/engine/conn"
	"github.com/Cell-Objects/mitosis-go/go/internal/engine/wire"
	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
	wshub "github.com/Cell-Objects/mitosis-go/go/internal/websockets/hub"
)

var _ wshub.Events = (*Host)(nil)

var errUnsampled = errors.New("the engine's answer carried no positions")

var errOtherReply = errors.New("the engine answered a socket event with a reply of another kind")

type event struct {
	id      uint64
	request uint64
	cell    string
	node    *conn.Node
	sock    *socket
	message bool
	closed  bool
	cost    int
	finish  func()
	upload  *conn.SendStream

	started   chan struct{}
	startOnce sync.Once
	settled   chan struct{}

	answered bool
	batches  []*wshub.Batch
}

func (ev *event) start() { ev.startOnce.Do(func() { close(ev.started) }) }

func (h *Host) Message(ctx context.Context, s wshub.Socket, m wshub.Message) error {
	if s.Cell == "" {
		return h.workerMessage(ctx, s, m)
	}
	h.mu.Lock()
	sock := h.socketLocked(s)
	lost := sock.lost
	h.mu.Unlock()
	if lost {
		return ErrLost
	}
	cost := len(m.Data) + messageCost
	if err := h.reserve(ctx, sock, cost); err != nil {
		return err
	}
	in := &wire.WsIn{WsId: s.ID}
	switch {
	case len(m.Data) > inlineLimit:
		in.Data = &wire.WsIn_Large{Large: &wire.WsStream{Text: m.Text}}
	case m.Text:
		in.Data = &wire.WsIn_Text{Text: string(m.Data)}
	default:
		in.Data = &wire.WsIn_Binary{Binary: m.Data}
	}
	ev, err := h.deliver(ctx, sock, &wire.ToEngine{Msg: &wire.ToEngine_WsIn{WsIn: in}}, cost, m.Data)
	if err != nil {
		h.release(sock, cost)
		return err
	}
	select {
	case <-ev.started:
		return nil
	case <-ctx.Done():
		return context.Cause(ctx)
	case <-h.ctx.Done():
		return ErrClosed
	}
}

func (h *Host) Room(ctx context.Context, s wshub.Socket) error {
	h.mu.Lock()
	sock := h.sockets[s.ID]
	h.mu.Unlock()
	if sock == nil {
		return nil
	}
	return h.reserve(ctx, sock, 0)
}

func (h *Host) Closed(ctx context.Context, s wshub.Socket, end wshub.Close) error {
	if s.Cell == "" {
		return h.workerClosed(ctx, s, end)
	}
	h.mu.Lock()
	sock := h.socketLocked(s)
	lost := sock.lost
	h.mu.Unlock()
	if lost {
		return nil
	}
	closed := &wire.WsClosed{WsId: s.ID, Code: uint32(end.Code), Reason: end.Reason, WasClean: end.Clean}
	ev, err := h.deliver(ctx, sock, &wire.ToEngine{Msg: &wire.ToEngine_WsClosed{WsClosed: closed}}, 0, nil)
	if routed := (*routeError)(nil); errors.As(err, &routed) {
		err = fmt.Errorf("route WebSocket close %s: %v", sock.cell, routed.err)
	}
	if err != nil {
		h.forget(sock)
		return err
	}
	select {
	case <-ev.settled:
		return nil
	case <-ctx.Done():
		return context.Cause(ctx)
	case <-h.ctx.Done():
		return ErrClosed
	}
}

func (h *Host) Detached(s wshub.Socket) {
	h.mu.Lock()
	sock := h.sockets[s.ID]
	if sock != nil {
		delete(h.sockets, s.ID)
		h.detachLocked(sock)
		if sock.expiry != nil {
			sock.expiry.Stop()
		}
		if sock.restart != nil {
			sock.restart.Stop()
		}
	}
	h.mu.Unlock()
	if sock != nil && sock.worker {
		h.giveBack(sock)
	}
	if s.Cell != "" {
		h.opts.Cells.Closed(s.Cell, s.ID)
	}
}

func (h *Host) reserve(ctx context.Context, sock *socket, cost int) error {
	for {
		h.mu.Lock()
		if sock.inflight < h.opts.Inbound {
			sock.inflight += cost
			h.mu.Unlock()
			return nil
		}
		room := sock.room
		h.mu.Unlock()
		select {
		case <-room:
		case <-ctx.Done():
			return context.Cause(ctx)
		case <-h.ctx.Done():
			return ErrClosed
		}
	}
}

func (h *Host) release(sock *socket, cost int) {
	if cost == 0 {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	sock.inflight -= cost
	close(sock.room)
	sock.room = make(chan struct{})
}

func (h *Host) deliver(ctx context.Context, sock *socket, m *wire.ToEngine, cost int, data []byte) (*event, error) {
	client := h.opts.Host.NextRequest()
	request, finish, err := h.opts.Cells.Route(ctx, sock.cell, sock.id, client)
	if errors.Is(err, ErrRemote) {
		return nil, err
	}
	if err != nil {
		return nil, &routeError{err}
	}
	node, epoch, err := h.opts.Host.Track(sock.cell, client)
	if err != nil {
		finish()
		return nil, err
	}
	ev := &event{
		id: client, request: request, cell: sock.cell, node: node, sock: sock, cost: cost, finish: finish,
		message: m.GetWsIn() != nil, closed: m.GetWsClosed() != nil, started: make(chan struct{}), settled: make(chan struct{}),
	}
	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		h.opts.Host.Untrack(client)
		finish()
		return nil, ErrClosed
	}
	h.events[client] = ev
	var told *int64
	if sock.autoNew {
		at := sock.autoAt
		told, sock.autoNew = &at, false
	}
	h.mu.Unlock()
	if in := m.GetWsIn(); in != nil {
		in.AutoResponseAtMs = told
	} else if closed := m.GetWsClosed(); closed != nil {
		closed.AutoResponseAtMs = told
	}
	m.Cell, m.Epoch, m.ReqId = sock.cell, epoch, client
	if large := m.GetWsIn().GetLarge(); large != nil {
		if err := h.deliverLarge(ctx, ev, node, m, large, data); err != nil {
			h.unsent(ev)
			return nil, err
		}
		return ev, nil
	}
	if _, err := node.AskThen(ctx, m, func(o conn.Outcome[*wire.FromEngine]) {
		reply, err := conn.SaidOf(o)
		h.answered(ev, reply, err)
	}); err != nil {
		h.unsent(ev)
		return nil, err
	}
	return ev, nil
}

func (h *Host) deliverLarge(ctx context.Context, ev *event, node *conn.Node, m *wire.ToEngine, large *wire.WsStream, data []byte) error {
	upload := &conn.Upload{Length: int64(len(data)), Name: func(handle uint64) { large.Stream = handle }}
	sent := make(chan error, 1)
	life, end := h.until(node)
	h.work.Go(func() {
		defer end()
		o := node.AskWith(life, m, conn.Options[*wire.FromEngine]{
			Queue:   ctx,
			Uploads: []*conn.Upload{upload},
			Sent: func(uint64) {
				stream := upload.Stream()
				h.mu.Lock()
				ev.upload = stream
				h.mu.Unlock()
				h.work.Go(func() {
					if _, err := stream.Write(life, data); err != nil {
						stream.Reset(wire.StreamCode_STREAM_CODE_CANCELLED, "the message was not taken")
						return
					}
					_ = stream.End()
				})
				sent <- nil
			},
			OnLane: func(o conn.Outcome[*wire.FromEngine]) {
				reply, err := conn.SaidOf(o)
				h.answered(ev, reply, err)
			},
		})
		select {
		case sent <- conn.ErrOf(o):
		default:
		}
	})
	return <-sent
}

func (h *Host) uploadOf(ev *event) *conn.SendStream {
	h.mu.Lock()
	defer h.mu.Unlock()
	return ev.upload
}

func (h *Host) unsent(ev *event) {
	h.mu.Lock()
	delete(h.events, ev.id)
	h.mu.Unlock()
	h.opts.Host.Untrack(ev.id)
	ev.finish()
}

func (h *Host) answered(ev *event, reply *wire.FromEngine, failure error) {
	h.mu.Lock()
	ev.answered = true
	batches := ev.batches
	ev.batches = nil
	delete(h.events, ev.id)
	h.mu.Unlock()
	if ev.closed {
		h.told(ev.sock.id, ev.node)
	}
	ev.start()
	holds := func(context.Context, error) error { return nil }
	if failure == nil {
		holds = h.opts.Host.Holds(ev.id)
	}
	h.work.Go(func() { h.settle(ev, reply, failure, batches, holds) })
}

func (h *Host) settle(ev *event, reply *wire.FromEngine, failure error, batches []*wshub.Batch, holds func(context.Context, error) error) {
	defer close(ev.settled)
	defer ev.finish()
	defer h.release(ev.sock, ev.cost)
	if failure != nil {
		held(batches).Refuse()
		if upload := h.uploadOf(ev); upload != nil {
			upload.Reset(wire.StreamCode_STREAM_CODE_CANCELLED, "the engine is gone")
		}
		if ev.message {
			h.mu.Lock()
			holder := ev.sock.node
			if holder == ev.node {
				holder = nil
			}
			ev.sock.lost, ev.sock.adopt = true, false
			h.mu.Unlock()
			h.hub.Close(ev.sock.id, 1011, "the engine behind this WebSocket restarted")
			if holder != nil {
				h.work.Go(func() { h.forgetAt(holder, ev.sock.id) })
			}
		}
		return
	}
	var fault *wire.Error
	var positions *wire.GatePositions
	other := false
	if in := reply.GetWsInReply(); in != nil {
		fault, positions = in.GetError(), in.GetPositions()
	} else if closed := reply.GetWsClosedReply(); closed != nil {
		fault, positions = closed.GetError(), closed.GetPositions()
	} else if open := reply.GetWsOpenReply(); open != nil {
		fault, positions = open.GetError(), open.GetPositions()
	} else {
		other = true
	}
	err := conn.ErrorOf(fault)
	if other {
		err = errOtherReply
	}
	if held := holds(h.ctx, err); held != nil {
		err = held
	}
	switch {
	case err == nil && positions != nil:
		h.output(ev, batches, positions.Write, positions.Observed)
		return
	case err == nil:
		err = errUnsampled
	}
	for _, b := range batches {
		b.Discard()
	}
	if upload := h.uploadOf(ev); upload != nil {
		upload.Reset(wire.StreamCode_STREAM_CODE_CANCELLED, "the message was refused")
	}
	if kind, ok := cellhost.KindOf(err); ok && wire.NotAdmitted(kind) && positions == nil {
		h.opts.Host.Untrack(ev.id)
	}
	if positions != nil && positions.Write != nil {
		h.output(ev, nil, positions.Write, nil)
	}
	if ev.message {
		failure := err.Error()
		if refused, ok := err.(*conn.PeerError); ok {
			failure = refused.Words()
		}
		h.log.Warn("WebSocket message delivery failed", logline.Target("cellobjects::websocket"),
			"scope", ev.cell, "ws_id", ev.sock.id, "failure", logline.Display(failure))
		h.hub.Close(ev.sock.id, 1011, "WebSocket message delivery failed")
	}
}

func (h *Host) output(ev *event, batches []*wshub.Batch, write, observed *uint64) {
	w, o := maybe(write), maybe(observed)
	if len(batches) == 0 && w.IsNone() {
		return
	}
	if err := h.opts.Cells.Output(ev.request, ev.cell, held(batches), w, o); err != nil {
		h.log.Warn("the gate did not take a WebSocket event's output", "cell", ev.cell, "ws_id", ev.sock.id, logline.Error(err))
	}
}

func maybe(v *uint64) option.Opt[uint64] {
	if v == nil {
		return option.None[uint64]()
	}
	return option.Some(*v)
}

type routeError struct{ err error }

func (e *routeError) Error() string { return e.err.Error() }
func (e *routeError) Unwrap() error { return e.err }
