package hub

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/line"
	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/parts"
)

const (
	DefaultMaxMessage = 64<<20 - 1
	DefaultBacklog    = 32 << 20
	UnattachedLimit   = 2 * time.Minute
	unattachedMax     = 4096
	closedMemory      = 4096
)

var ErrShutdown = errors.New("the node is shutting down")

type Socket struct {
	ID           uint64
	Cell         string
	Hibernatable bool
}

type Events interface {
	Message(ctx context.Context, socket Socket, message Message) error
	Room(ctx context.Context, socket Socket) error
	Closed(ctx context.Context, socket Socket, end Close) error
	Detached(socket Socket)
}

type Options struct {
	Events               Events `required:"hears what a client sends"`
	Log                  *slog.Logger
	MaxMessage           int64
	Backlog              int
	Unfinished           *line.Unfinished `required:"bounds what the messages of all clients take that have not reached their object"`
	Unread               *line.Unfinished `required:"bounds what waits for all clients that do not read"`
	Unattached           time.Duration
	FlushWait, CloseWait time.Duration
	AutoResponded        func(socket Socket) `required:"tells the engine that the hub answered for the cell"`
}

type Hub struct {
	options Options
	ctx     context.Context
	cancel  context.CancelCauseFunc

	mu         sync.Mutex
	draining   bool
	sockets    map[uint64]*entry
	unattached int
	automatic  map[string]autoResponse
	closed     map[uint64]struct{}
	closedRing []uint64
	closedNext int
	served     sync.WaitGroup
}

type autoResponse struct{ request, response string }

type entry struct {
	socket   Socket
	queue    *queue
	attached bool
	conn     *Conn
	expiry   *time.Timer
}

func NewHub(options Options) *Hub {
	parts.Must(options)
	if options.MaxMessage == 0 {
		options.MaxMessage = DefaultMaxMessage
	}
	if options.Backlog == 0 {
		options.Backlog = DefaultBacklog
	}
	if options.Unattached <= 0 {
		options.Unattached = UnattachedLimit
	}
	if options.FlushWait <= 0 {
		options.FlushWait = flushWait
	}
	if options.CloseWait <= 0 {
		options.CloseWait = closeWait
	}
	ctx, cancel := context.WithCancelCause(context.Background())
	return &Hub{
		options: options, ctx: ctx, cancel: cancel,
		sockets: map[uint64]*entry{}, automatic: map[string]autoResponse{}, closed: map[uint64]struct{}{},
	}
}

func (h *Hub) Waits() (unattached, flush, closing time.Duration) {
	return h.options.Unattached, h.options.FlushWait, h.options.CloseWait
}

func (h *Hub) queueOf(id uint64) *queue {
	h.mu.Lock()
	defer h.mu.Unlock()
	if e := h.sockets[id]; e != nil {
		return e.queue
	}
	if _, gone := h.closed[id]; gone || h.draining || h.unattached >= unattachedMax {
		return nil
	}
	e := &entry{socket: Socket{ID: id}, queue: newQueue(h.options.Backlog, h.options.Unread)}
	e.expiry = time.AfterFunc(h.options.Unattached, func() { h.Forget(id) })
	h.sockets[id] = e
	h.unattached++
	return e.queue
}

func (h *Hub) Send(id uint64, frames ...Frame) {
	h.add(nil, id, frames)
}

func (h *Hub) add(batch *Batch, id uint64, frames []Frame) {
	queue := h.queueOf(id)
	if queue == nil || !queue.add(batch, frames...) {
		h.options.Log.Warn("dropped a frame for a closed WebSocket", "ws_id", id)
	}
}

type Addressed struct {
	ID    uint64
	Frame Frame
}

func (h *Hub) Hold(frames []Addressed) *Batch {
	batch := &Batch{}
	for _, frame := range frames {
		h.add(batch, frame.ID, []Frame{frame.Frame})
	}
	return batch
}

func (h *Hub) Close(id uint64, code uint16, reason string) {
	h.add(nil, id, []Frame{{Close: &Close{Code: code, Reason: reason}}})
}

func (h *Hub) CloseCell(cell string, code uint16, reason string) {
	for _, e := range h.ofCell(cell) {
		e.queue.add(nil, Frame{Close: &Close{Code: code, Reason: reason}})
	}
}

func (h *Hub) BreakCell(cell string, code uint16, reason string) {
	for _, e := range h.ofCell(cell) {
		e.queue.mu.Lock()
		if !e.queue.ended {
			e.queue.breakLocked(Close{Code: code, Reason: reason})
		}
		e.queue.mu.Unlock()
		e.queue.wake()
	}
}

func (h *Hub) ofCell(cell string) []*entry {
	h.mu.Lock()
	defer h.mu.Unlock()
	delete(h.automatic, cell)
	var entries []*entry
	for _, e := range h.sockets {
		if e.attached && e.socket.Cell == cell {
			entries = append(entries, e)
		}
	}
	return entries
}

func (h *Hub) SetAutoResponse(cell, request, response string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.automatic[cell] = autoResponse{request: request, response: response}
}

func (h *Hub) ClearAutoResponse(cell string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	delete(h.automatic, cell)
}

func (h *Hub) autoResponse(socket Socket, message []byte) (string, bool) {
	if !socket.Hibernatable {
		return "", false
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	pair, ok := h.automatic[socket.Cell]
	return pair.response, ok && pair.request == string(message)
}

func (h *Hub) Forget(id uint64) {
	h.mu.Lock()
	e := h.sockets[id]
	if e == nil || e.attached {
		h.mu.Unlock()
		return
	}
	h.removeLocked(e)
	h.mu.Unlock()
	e.queue.end()
}

func (h *Hub) removeLocked(e *entry) {
	if !e.attached {
		h.unattached--
		e.expiry.Stop()
	}
	delete(h.sockets, e.socket.ID)
	if len(h.closedRing) < closedMemory {
		h.closedRing = append(h.closedRing, e.socket.ID)
	} else {
		delete(h.closed, h.closedRing[h.closedNext])
		h.closedRing[h.closedNext] = e.socket.ID
		h.closedNext = (h.closedNext + 1) % closedMemory
	}
	h.closed[e.socket.ID] = struct{}{}
}

func (h *Hub) attach(socket Socket, conn *Conn) (*entry, bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.draining {
		return nil, false
	}
	e := h.sockets[socket.ID]
	if e == nil {
		e = &entry{queue: newQueue(h.options.Backlog, h.options.Unread)}
		h.sockets[socket.ID] = e
	} else if e.attached {
		return nil, false
	} else {
		h.unattached--
		e.expiry.Stop()
	}
	e.socket, e.attached, e.conn = socket, true, conn
	if conn != nil {
		e.queue.client.Store(conn)
		e.queue.mu.Lock()
		e.queue.broken = func() { _ = conn.SetWriteDeadline(time.Now().Add(h.options.CloseWait)) }
		if e.queue.ended {
			e.queue.broken()
		}
		e.queue.mu.Unlock()
	}
	h.served.Add(1)
	return e, true
}

func (h *Hub) detach(e *entry) {
	h.mu.Lock()
	h.removeLocked(e)
	h.mu.Unlock()
	e.queue.end()
	h.options.Events.Detached(e.socket)
	h.served.Done()
}

func (h *Hub) Reject(ctx context.Context, socket Socket, reason string) {
	e, ok := h.attach(socket, nil)
	if !ok {
		h.options.Events.Detached(socket)
		return
	}
	defer h.detach(e)
	if err := h.options.Events.Closed(ctx, socket, Close{Code: 1006, Reason: reason}); err != nil {
		closeDispatchFailed(h.options.Log, socket, err)
	}
}

func closeDispatchFailed(log *slog.Logger, socket Socket, err error) {
	log.Warn("WebSocket close dispatch failed", logline.Error(err), "scope", logline.Display(socket.Cell), "websocket", socket.ID)
}

func (h *Hub) Len() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.sockets) - h.unattached
}

func (h *Hub) AwaitReleased(ctx context.Context) error {
	h.mu.Lock()
	queues := make([]*queue, 0, len(h.sockets))
	for _, e := range h.sockets {
		queues = append(queues, e.queue)
	}
	h.mu.Unlock()
	for _, queue := range queues {
		if err := queue.awaitReleased(ctx); err != nil {
			return err
		}
	}
	return nil
}

func (q *queue) awaitReleased(ctx context.Context) error {
	for {
		waiting, changed := q.waiting()
		if !waiting {
			return nil
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return context.Cause(ctx)
		}
	}
}

func (h *Hub) Drain() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.draining = true
}

func (h *Hub) isDraining() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.draining
}

func (h *Hub) Shutdown(ctx context.Context) {
	h.Drain()
	h.mu.Lock()
	entries := make([]*entry, 0, len(h.sockets))
	for _, e := range h.sockets {
		entries = append(entries, e)
	}
	h.mu.Unlock()
	for _, e := range entries {
		if e.attached {
			e.queue.add(nil, Frame{Close: &Close{Code: 1012, Reason: "service restart"}})
		} else {
			h.Forget(e.socket.ID)
		}
	}
	done := make(chan struct{})
	go func() { h.served.Wait(); close(done) }()
	select {
	case <-done:
	case <-ctx.Done():
	}
	h.cancel(ErrShutdown)
	h.mu.Lock()
	for _, e := range h.sockets {
		if e.conn != nil {
			_ = e.conn.Close()
		}
	}
	h.mu.Unlock()
	<-done
}
