package host

import (
	"context"
	"errors"
	"net"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/cellhost"
	"github.com/Cell-Objects/mitosis-go/go/internal/engine/conn"
	"github.com/Cell-Objects/mitosis-go/go/internal/engine/wire"
	wshub "github.com/Cell-Objects/mitosis-go/go/internal/websockets/hub"
)

var (
	errNotAWorkersSocket = errors.New("the Worker answered with a WebSocket that is not its own")
	ErrWorkerEnded       = errors.New("the Worker's request of this WebSocket has ended")
)

func (h *Host) Worker(node *conn.Node, req, id, generation uint64) error {
	h.mu.Lock()
	sock := h.sockets[id]
	switch {
	case h.closed:
		h.mu.Unlock()
		return ErrClosed
	case !h.inRangeLocked(node, id):
		h.mu.Unlock()
		return errNotAWorkersSocket
	case sock == nil:
		sock = h.workerLocked(node, req, id)
	case !sock.worker || sock.node != node || sock.req != req || sock.registered:
		h.mu.Unlock()
		return errNotAWorkersSocket
	}
	if h.pending[req] == id {
		delete(h.pending, req)
	}
	watched := sock.watched
	sock.watched = true
	h.mu.Unlock()
	if !watched && !h.opts.Host.OnEnd(req, func(leaving bool) { h.workerEnded(sock, leaving) }) {
		h.workerEnded(sock, false)
		return ErrWorkerEnded
	}
	h.mu.Lock()
	sock.registered, sock.generation = true, generation
	ended := sock.ended
	if !ended && !h.closed && !sock.attached {
		sock.expiry = time.AfterFunc(h.opts.Unclaimed, func() { h.workerUnclaimed(sock) })
	}
	h.mu.Unlock()
	if ended {
		h.mu.Lock()
		if h.sockets[id] == sock {
			delete(h.sockets, id)
		}
		h.mu.Unlock()
		h.hub.Forget(id)
		return ErrWorkerEnded
	}
	return nil
}

func (h *Host) Bound(node *conn.Node, req, id, generation uint64, stream net.Conn) error {
	served, err := wshub.UpgradeStream(stream)
	if err != nil {
		return err
	}
	if err := h.Worker(node, req, id, generation); err != nil {
		return err
	}
	h.work.Go(func() { h.Serve(h.ctx, wshub.Socket{ID: id}, served) })
	return nil
}

func (h *Host) workerUnclaimed(sock *socket) {
	h.mu.Lock()
	unclaimed := h.sockets[sock.id] == sock && !sock.attached && !h.closed
	h.mu.Unlock()
	if unclaimed {
		h.work.Go(func() { h.hub.Reject(h.ctx, wshub.Socket{ID: sock.id}, "no client took the WebSocket") })
	}
}

func (h *Host) workerLocked(node *conn.Node, req, id uint64) *socket {
	sock := &socket{id: id, worker: true, node: node, req: req, room: make(chan struct{})}
	h.sockets[id] = sock
	return sock
}

func (h *Host) Replaced(old func(generation uint64) bool, after time.Duration) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, sock := range h.sockets {
		if !sock.worker || !sock.registered || sock.restart != nil || !old(sock.generation) {
			continue
		}
		id := sock.id
		sock.restart = time.AfterFunc(after, func() { h.hub.Close(id, 1012, "service restart") })
	}
}

func (h *Host) workerMessage(ctx context.Context, s wshub.Socket, m wshub.Message) error {
	h.mu.Lock()
	sock := h.sockets[s.ID]
	ok := sock != nil && sock.worker && sock.registered && !sock.lost && !sock.ended
	var node *conn.Node
	if ok {
		node = sock.node
	}
	h.mu.Unlock()
	if !ok {
		return errWorkerSockets
	}
	cost := len(m.Data) + messageCost
	if err := h.reserve(ctx, sock, cost); err != nil {
		return err
	}
	h.mu.Lock()
	sock.costs = append(sock.costs, cost)
	h.mu.Unlock()
	in := &wire.WsIn{WsId: s.ID}
	switch {
	case len(m.Data) > inlineLimit:
		in.Data = &wire.WsIn_Large{Large: &wire.WsStream{Text: m.Text}}
	case m.Text:
		in.Data = &wire.WsIn_Text{Text: string(m.Data)}
	default:
		in.Data = &wire.WsIn_Binary{Binary: m.Data}
	}
	err := h.workerSend(ctx, node, &wire.ToEngine{Msg: &wire.ToEngine_WsIn{WsIn: in}}, m.Data)
	if err == nil {
		return nil
	}
	h.mu.Lock()
	popped := 0
	if n := len(sock.costs); n > 0 {
		popped = sock.costs[n-1]
		sock.costs = sock.costs[:n-1]
	}
	h.mu.Unlock()
	h.release(sock, popped)
	if ctx.Err() != nil {
		return err
	}
	reason := "the Worker could not take the message"
	select {
	case <-node.Failed():
		reason = "the engine behind this WebSocket restarted"
	default:
	}
	h.hub.Close(s.ID, 1011, reason)
	return nil
}

func (h *Host) workerClosed(ctx context.Context, s wshub.Socket, end wshub.Close) error {
	h.mu.Lock()
	sock := h.sockets[s.ID]
	ok := sock != nil && sock.worker && sock.registered && !sock.lost && !sock.ended
	var node *conn.Node
	if ok {
		sock.closing, node = true, sock.node
	}
	h.mu.Unlock()
	if !ok {
		return nil
	}
	closed := &wire.WsClosed{WsId: s.ID, Code: uint32(end.Code), Reason: end.Reason, WasClean: end.Clean}
	return h.workerSend(ctx, node, &wire.ToEngine{Msg: &wire.ToEngine_WsClosed{WsClosed: closed}}, nil)
}

func (h *Host) workerSend(ctx context.Context, node *conn.Node, m *wire.ToEngine, data []byte) error {
	ctx, done := h.untilBoth(ctx, node)
	defer done()
	var upload *conn.SendStream
	if large := m.GetWsIn().GetLarge(); large != nil {
		var err error
		if upload, err = node.OpenStream(conn.Owner{}, int64(len(data))); err != nil {
			return err
		}
		large.Stream = upload.Handle()
	}
	answered := make(chan error, 1)
	if _, err := node.AskThen(ctx, m, func(o conn.Outcome[*wire.FromEngine]) {
		reply, err := conn.SaidOf(o)
		if err == nil {
			if in := reply.GetWsInReply(); in != nil {
				err = conn.ErrorOf(in.GetError())
			} else if closed := reply.GetWsClosedReply(); closed != nil {
				err = conn.ErrorOf(closed.GetError())
			}
		}
		answered <- err
	}); err != nil {
		if upload != nil {
			upload.Reset(wire.StreamCode_STREAM_CODE_CANCELLED, "the message was not sent")
		}
		return err
	}
	if upload != nil {
		if _, err := upload.Write(ctx, data); err != nil {
			upload.Reset(wire.StreamCode_STREAM_CODE_CANCELLED, "the message was not taken")
		} else {
			_ = upload.End()
		}
	}
	return <-answered
}

func (h *Host) untilBoth(ctx context.Context, node *conn.Node) (context.Context, func()) {
	ctx, cancel := context.WithCancelCause(ctx)
	h.work.Go(func() {
		select {
		case <-node.Failed():
			cancel(ErrLost)
		case <-h.ctx.Done():
			cancel(ErrClosed)
		case <-ctx.Done():
		}
	})
	return ctx, func() { cancel(nil) }
}

func (h *Host) onTaken(_ context.Context, e *cellhost.Event) {
	taken := e.Message.GetWsTaken()
	h.mu.Lock()
	sock := h.sockets[taken.GetWsId()]
	if sock == nil || !sock.worker || sock.node != e.Node {
		h.mu.Unlock()
		h.refuse(e, "WsTaken names no Worker socket of this engine")
		return
	}
	total := 0
	for n := taken.GetMessages(); n > 0 && len(sock.costs) > 0; n-- {
		total += sock.costs[0]
		sock.costs = sock.costs[1:]
	}
	h.mu.Unlock()
	h.release(sock, total)
}

func (h *Host) workerOut(ctx context.Context, e *cellhost.Event, out *wire.WsOut) {
	req := e.Message.GetReqId()
	var watch []*socket
	h.mu.Lock()
	for _, f := range out.GetFrames() {
		id := f.GetWsId()
		_, waiting := h.pending[req]
		if h.sockets[id] == nil && h.detached[id] == nil && !h.closed && !waiting && h.inRangeLocked(e.Node, id) {
			sock := h.workerLocked(e.Node, req, id)
			sock.watched = true
			h.pending[req] = id
			watch = append(watch, sock)
		}
	}
	h.mu.Unlock()
	for _, sock := range watch {
		if !h.opts.Host.OnEnd(req, func(leaving bool) { h.workerEnded(sock, leaving) }) {
			h.workerEnded(sock, false)
		}
	}
	frames, err := h.frames(ctx, e, out)
	batch := h.hub.Hold(frames)
	if big := (*tooBig)(nil); errors.As(err, &big) {
		h.hub.Close(big.id, 1009, big.Error())
		err = nil
	}
	batch.Release(err)
}

func (h *Host) workerEnded(sock *socket, leaving bool) {
	h.mu.Lock()
	if h.detached[sock.id] == sock.node {
		delete(h.detached, sock.id)
	}
	if h.sockets[sock.id] != sock || sock.ended {
		h.mu.Unlock()
		return
	}
	sock.ended = true
	if sock.restart != nil {
		sock.restart.Stop()
	}
	if h.pending[sock.req] == sock.id {
		delete(h.pending, sock.req)
	}
	closing := !sock.closing && !sock.lost
	pending := !sock.registered
	if pending {
		delete(h.sockets, sock.id)
	}
	node := sock.node
	h.mu.Unlock()
	h.giveBack(sock)
	switch {
	case pending:
		h.hub.Forget(sock.id)
	case !closing:
	case leaving:
		h.hub.Close(sock.id, 1001, "request ended")
	default:
		reason := "the Worker's request ended"
		select {
		case <-node.Failed():
			reason = "the engine behind this WebSocket restarted"
		default:
		}
		h.hub.Close(sock.id, 1011, reason)
	}
}

func (h *Host) giveBack(sock *socket) {
	h.mu.Lock()
	total := 0
	for _, cost := range sock.costs {
		total += cost
	}
	sock.costs = nil
	h.mu.Unlock()
	h.release(sock, total)
}
