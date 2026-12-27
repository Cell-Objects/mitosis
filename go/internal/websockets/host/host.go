package host

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/alarm/fleetclock"
	"github.com/Cell-Objects/mitosis-go/go/internal/cellhost"
	"github.com/Cell-Objects/mitosis-go/go/internal/engine/conn"
	"github.com/Cell-Objects/mitosis-go/go/internal/engine/wire"
	"github.com/Cell-Objects/mitosis-go/go/internal/line"
	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/parts"
	wshub "github.com/Cell-Objects/mitosis-go/go/internal/websockets/hub"
)

const (
	DefaultInbound = 4 << 20
	messageCost    = 64
	inlineLimit    = 1 << 20
	maxLarge       = 32 << 20
	adoptBatch     = 1 << 20
	announcedLimit = wshub.UnattachedLimit
)

var (
	ErrLost          = errors.New("the engine that held this WebSocket is gone")
	ErrClosed        = errors.New("the WebSocket host is closed")
	errWorkerSockets = errors.New("no open WebSocket of a Worker's request here")
)

type Options struct {
	Host                 *cellhost.Host `required:"the engines' side of a WebSocket"`
	Cells                Cells          `required:"the actor's side of a WebSocket"`
	Log                  *slog.Logger   `required:"the node's log"`
	MaxMessage           int64
	Backlog              int
	Inbound              int
	Now                  func() time.Time `optional:"the system's clock"`
	Unclaimed            time.Duration
	FlushWait, CloseWait time.Duration
	Unfinished           *line.Unfinished `required:"bounds what the messages of all clients take that have not reached their object"`
	Unread               *line.Unfinished `required:"bounds what waits for all clients that do not read"`
}

type Host struct {
	opts Options
	log  *slog.Logger
	hub  *wshub.Hub
	ctx  context.Context
	stop context.CancelFunc
	work sync.WaitGroup

	mu          sync.Mutex
	sockets     map[uint64]*socket
	auto        map[string]*wire.WsAutoResponse
	autoVersion map[string]version
	detached    map[uint64]*conn.Node
	engines     map[string]*conn.Node
	events      map[uint64]*event
	ranges      map[*conn.Node]uint64
	pending     map[uint64]uint64
	closed      bool

	dropped atomic.Uint64
	late    atomic.Uint64
	invalid atomic.Uint64
}

type socket struct {
	id           uint64
	cell         string
	node         *conn.Node
	tags         []string
	attachment   []byte
	hibernatable bool
	protocol     string
	version      version
	closeSent    bool
	endTold      bool
	noteVersion  uint64
	autoAt       int64
	autoNew      bool
	noting       bool
	attached     bool
	lost         bool
	adopt        bool
	reserved     bool
	closedEarly  *ClosedError
	expiry       *time.Timer
	inflight     int
	room         chan struct{}

	worker, registered, watched, closing, ended bool
	req, generation                             uint64
	costs                                       []int
	restart                                     *time.Timer
}

func New(options Options) *Host {
	parts.Must(options)
	if options.Inbound <= 0 {
		options.Inbound = DefaultInbound
	}
	if options.Now == nil {
		options.Now = fleetclock.Now
	}
	if options.Unclaimed <= 0 {
		options.Unclaimed = announcedLimit
	}
	ctx, stop := context.WithCancel(context.Background())
	h := &Host{
		opts: options, log: options.Log, ctx: ctx, stop: stop,
		sockets: map[uint64]*socket{}, auto: map[string]*wire.WsAutoResponse{}, autoVersion: map[string]version{},
		detached: map[uint64]*conn.Node{}, engines: map[string]*conn.Node{}, events: map[uint64]*event{},
		ranges: map[*conn.Node]uint64{}, pending: map[uint64]uint64{},
	}
	h.hub = wshub.NewHub(wshub.Options{
		Events: h, Log: options.Log, MaxMessage: options.MaxMessage, Backlog: options.Backlog,
		Unattached: options.Unclaimed, FlushWait: options.FlushWait, CloseWait: options.CloseWait,
		AutoResponded: h.autoResponded, Unfinished: options.Unfinished, Unread: options.Unread,
	})
	host := options.Host
	host.HandleEvents(cellhost.KindWsOut, h.onOut)
	host.HandleEvents(cellhost.KindWsInStarted, h.onStarted)
	host.HandleEvents(cellhost.KindWsState, h.onState)
	host.HandleEvents(cellhost.KindWsAutoResponse, h.onAutoResponse)
	host.HandleEvents(cellhost.KindWsTaken, h.onTaken)
	return h
}

func (h *Host) Hub() *wshub.Hub { return h.hub }

func (h *Host) Waits() (unclaimed, flush, closing time.Duration) {
	_, flush, closing = h.hub.Waits()
	return h.opts.Unclaimed, flush, closing
}

func (h *Host) Serve(ctx context.Context, s wshub.Socket, c net.Conn) {
	protocol := ""
	if ws, ok := c.(*wshub.Conn); ok {
		protocol = ws.Subprotocol()
	}
	h.mu.Lock()
	if s.Cell != "" {
		sock := h.socketLocked(s)
		sock.attached, sock.protocol = true, protocol
		if sock.expiry != nil {
			sock.expiry.Stop()
			sock.expiry = nil
		}
	} else if sock := h.sockets[s.ID]; sock != nil && sock.worker {
		sock.attached, sock.protocol = true, protocol
		if sock.expiry != nil {
			sock.expiry.Stop()
			sock.expiry = nil
		}
	}
	h.mu.Unlock()
	h.hub.Serve(ctx, s, c)
}

func (h *Host) Take(id uint64, cell string) (hibernatable, ok bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	sock := h.sockets[id]
	if sock == nil || sock.worker || sock.cell != cell || sock.node == nil || sock.lost || sock.attached {
		return false, false
	}
	sock.attached = true
	if sock.expiry != nil {
		sock.expiry.Stop()
		sock.expiry = nil
	}
	return sock.hibernatable, true
}

func (h *Host) Untake(id uint64, cell string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	sock := h.sockets[id]
	if sock == nil || sock.worker || sock.cell != cell || !sock.attached || h.closed {
		return
	}
	sock.attached = false
	if sock.expiry == nil {
		hibernatable := sock.hibernatable
		sock.expiry = time.AfterFunc(h.opts.Unclaimed, func() {
			h.mu.Lock()
			unclaimed := h.sockets[id] == sock && !sock.attached && !sock.lost && !h.closed
			h.mu.Unlock()
			if unclaimed {
				h.work.Go(func() {
					h.hub.Reject(h.ctx, wshub.Socket{ID: id, Cell: cell, Hibernatable: hibernatable}, "no client took the WebSocket")
				})
			}
		})
	}
}

func (h *Host) Announced(id uint64, cell string) (hibernatable, ok bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	sock := h.sockets[id]
	if sock == nil || sock.worker || sock.cell != cell || sock.node == nil || sock.lost || sock.attached {
		return false, false
	}
	return sock.hibernatable, true
}

func (h *Host) Reject(ctx context.Context, s wshub.Socket, reason string) {
	h.hub.Reject(ctx, s, reason)
}

func (h *Host) Shutdown(ctx context.Context) { h.hub.Shutdown(ctx) }

func (h *Host) Close() {
	h.mu.Lock()
	h.closed = true
	for _, sock := range h.sockets {
		if sock.expiry != nil {
			sock.expiry.Stop()
		}
		if sock.restart != nil {
			sock.restart.Stop()
		}
	}
	h.mu.Unlock()
	h.stop()
	h.work.Wait()
}

func (h *Host) Range(node *conn.Node, first uint64) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.ranges[node] = first
}

func (h *Host) inRangeLocked(node *conn.Node, id uint64) bool {
	first, ok := h.ranges[node]
	return ok && id>>32 == first>>32
}

func (h *Host) Dropped() uint64 { return h.dropped.Load() }

func (h *Host) socketLocked(s wshub.Socket) *socket {
	sock := h.sockets[s.ID]
	if sock == nil {
		sock = &socket{id: s.ID, cell: s.Cell, hibernatable: s.Hibernatable, room: make(chan struct{})}
		h.sockets[s.ID] = sock
	}
	return sock
}

func (h *Host) autoResponded(s wshub.Socket) {
	at := h.opts.Now().UnixMilli()
	h.mu.Lock()
	sock := h.sockets[s.ID]
	if sock == nil {
		h.mu.Unlock()
		return
	}
	sock.autoAt, sock.autoNew = at, true
	node, push := sock.node, sock.node != nil && !sock.noting && !h.closed
	if push {
		sock.noting = true
	}
	h.mu.Unlock()
	if push {
		h.work.Go(func() { h.note(sock, node) })
	}
}

func (h *Host) note(sock *socket, node *conn.Node) {
	for {
		h.mu.Lock()
		at := sock.autoAt
		sock.noteVersion++
		noted := sock.noteVersion
		h.mu.Unlock()
		ctx, done := h.until(node)
		err := conn.ErrOf(node.Ask(ctx, &wire.ToEngine{Msg: &wire.ToEngine_WsNote{WsNote: &wire.WsNote{
			WsId: sock.id, AutoResponseAtMs: &at, Version: noted,
		}}}))
		done()
		h.mu.Lock()
		switch {
		case err != nil || sock.node != node:
			sock.noting = false
			h.mu.Unlock()
			return
		case sock.autoAt == at:
			sock.noting, sock.autoNew = false, false
			h.mu.Unlock()
			return
		}
		h.mu.Unlock()
	}
}

func (h *Host) forget(sock *socket) {
	h.mu.Lock()
	node := sock.node
	h.mu.Unlock()
	if node == nil {
		return
	}
	h.forgetAt(node, sock.id)
}

func (h *Host) forgetAt(node *conn.Node, id uint64) {
	ctx, done := h.until(node)
	defer done()
	if conn.ErrOf(node.Ask(ctx, &wire.ToEngine{Msg: &wire.ToEngine_WsNote{WsNote: &wire.WsNote{WsId: id, Forget: true}}})) == nil {
		h.told(id, node)
	}
}

func (h *Host) until(node *conn.Node) (context.Context, func()) {
	ctx, cancel := context.WithCancelCause(h.ctx)
	h.work.Go(func() {
		select {
		case <-node.Failed():
			cancel(ErrLost)
		case <-ctx.Done():
		}
	})
	return ctx, func() { cancel(nil) }
}

func (h *Host) Lost(node *conn.Node) (closed, kept int) {
	h.mu.Lock()
	for id, holder := range h.detached {
		if holder == node {
			delete(h.detached, id)
		}
	}
	var closing []uint64
	var workers []*socket
	delete(h.ranges, node)
	for _, sock := range h.sockets {
		switch {
		case sock.node != node || sock.lost:
		case sock.worker && sock.ended:
			sock.lost = true
		case sock.hibernatable && sock.attached:
			sock.node, sock.adopt = nil, true
			kept++
		default:
			sock.lost = true
			closing = append(closing, sock.id)
			if sock.worker {
				workers = append(workers, sock)
			}
		}
	}
	h.mu.Unlock()
	for _, sock := range workers {
		h.giveBack(sock)
	}
	for _, id := range closing {
		h.hub.Close(id, 1011, "the engine behind this WebSocket restarted")
	}
	return len(closing), kept
}

func (h *Host) Adopt(ctx context.Context, cell string, epoch uint64) error {
	node, opened := h.opts.Host.Opened(cell, epoch)
	h.mu.Lock()
	delete(h.autoVersion, cell)
	if opened == nil {
		h.engines[cell] = node
	}
	for _, sock := range h.sockets {
		if sock.cell == cell {
			sock.version = version{}
		}
	}
	var adopting []*socket
	var sockets []*wire.WsAdoptSocket
	for _, sock := range h.sockets {
		if sock.cell == cell && sock.adopt && !sock.lost {
			adopting = append(adopting, sock)
			record := &wire.WsAdoptSocket{
				WsId: sock.id, Tags: sock.tags, Attachment: sock.attachment, Protocol: sock.protocol, CloseSent: sock.closeSent,
			}
			if at := sock.autoAt; at != 0 {
				record.AutoResponseAtMs = &at
				sock.autoNew = false
			}
			sockets = append(sockets, record)
		}
	}
	pair := h.auto[cell]
	h.mu.Unlock()
	if len(adopting) == 0 {
		return nil
	}
	if opened != nil {
		return opened
	}
	var refusal error
	taken := 0
	took, over := map[*socket]bool{}, false
	for len(sockets) > taken && refusal == nil {
		batch, size := []*wire.WsAdoptSocket{}, 0
		for _, record := range sockets[taken:] {
			if len(batch) > 0 && size+len(record.Attachment)+64 > adoptBatch {
				break
			}
			batch, size = append(batch, record), size+len(record.Attachment)+64
			for _, tag := range record.Tags {
				size += len(tag)
			}
		}
		these := adopting[taken : taken+len(batch)]
		err := conn.ErrOf(node.AskWith(ctx, &wire.ToEngine{Cell: cell, Epoch: epoch, Msg: &wire.ToEngine_WsAdopt{WsAdopt: &wire.WsAdopt{
			Sockets: batch, AutoResponse: pair,
		}}}, conn.Options[*wire.FromEngine]{OnLane: func(o conn.Outcome[*wire.FromEngine]) {
			if conn.ErrOf(o) != nil {
				return
			}
			h.mu.Lock()
			defer h.mu.Unlock()
			for _, sock := range these {
				if !over && sock.adopt && !sock.lost {
					sock.node, sock.adopt = node, false
					took[sock] = true
				}
			}
		}}))
		if err != nil {
			refusal = err
			break
		}
		taken += len(batch)
	}
	h.mu.Lock()
	over = true
	var closing, adopted, forgetting []*socket
	for i, sock := range adopting {
		switch {
		case sock.lost && i < taken:
			forgetting = append(forgetting, sock)
		case took[sock]:
			adopted = append(adopted, sock)
		case !sock.adopt || sock.lost:
		default:
			sock.lost, sock.adopt = true, false
			closing = append(closing, sock)
		}
	}
	h.mu.Unlock()
	for _, sock := range forgetting {
		h.work.Go(func() { h.forgetAt(node, sock.id) })
	}
	for _, sock := range closing {
		h.hub.Close(sock.id, 1011, "the WebSocket could not be given to the restarted engine")
	}
	for _, sock := range adopted {
		if err := h.opts.Cells.Opened(ctx, cell, sock.id, true); err != nil {
			h.log.Warn("the core did not take an adopted WebSocket", "cell", cell, "ws_id", sock.id, logline.Error(err))
			h.hub.Close(sock.id, 1012, "the object behind this WebSocket is not on this node")
		}
	}
	if refusal != nil {
		h.log.Warn("the engine did not adopt the WebSockets of a cell", "event", "wshost_adopt_refused",
			"cell", cell, "adopted", len(adopted), "closed", len(closing), logline.Error(refusal))
	}
	return nil
}
