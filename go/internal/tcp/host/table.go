package host

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/engine/conn"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/parts"
	"github.com/Cell-Objects/mitosis-go/go/internal/tcp/client"
)

const PerRequest = 6

type full string

func (f full) Error() string { return string(f) }

type cut string

func (c cut) Error() string { return "The socket was closed: " + string(c) }

const (
	errNodeFull   = full("this node holds as many TCP connections of Workers as it may")
	errObjectGone = cut("its Durable Object has stopped")
)

var (
	errRequestFull = full(fmt.Sprintf("a Worker's request may hold at most %d TCP connections at once", PerRequest))
	errLingerFull  = errors.New("this node waits for the peers of as many ended TCP connections as it may")
	errRequestOver = errors.New("the request that opened the connection is over")
	errNodeStops   = errors.New("the node stops")
)

type Cells interface {
	OnEnd(id uint64, ended func(leaving bool)) bool
}

type Core interface {
	WebSocketOpened(ctx context.Context, cell string, id uint64, kind core.WebSocketKind) error
	WebSocketClosed(cell string, id uint64)
}

type TableOptions struct {
	Cells     Cells `required:"says when a Worker's request is over, so that its connections end with it"`
	Core      Core  `required:"counts each object's connections, and keeps the object in memory for them"`
	Workers   int
	PerObject int
}

type Table struct {
	TableOptions
	ctx  context.Context
	stop context.CancelCauseFunc
	work sync.WaitGroup

	mu              sync.Mutex
	last            uint64
	entries         map[uint64]*entry
	holders         map[string]map[owner]*holder
	held, lingering int
}

func NewTable(options TableOptions) *Table {
	parts.Must(options)
	ctx, stop := context.WithCancelCause(context.Background())
	return &Table{
		TableOptions: options, ctx: ctx, stop: stop,
		entries: map[uint64]*entry{}, holders: map[string]map[owner]*holder{},
	}
}

func (t *Table) Close() {
	t.mu.Lock()
	t.stop(errNodeStops)
	for _, e := range t.entries {
		switch {
		case e.peer == nil:
		case e.pump != nil && e.pump.wrote.Load():
			e.peer.Hurry()
		default:
			e.peer.Abort()
		}
	}
	t.mu.Unlock()
	t.work.Wait()
}

func IsID(id uint64) bool { return id&idBit != 0 }

const idBit = 1 << 63

func (t *Table) CloseSocket(id uint64, reason string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if e := t.entries[id]; e != nil {
		e.end(cut(reason))
	}
}

func (t *Table) CloseScope(cell, reason string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, h := range t.holders[cell] {
		h.end(cut(reason))
	}
	delete(t.holders, cell)
}

func (t *Table) Unregister(id uint64) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if e := t.entries[id]; e != nil {
		e.counted = false
	}
}

type owner struct {
	node *conn.Node
	app  string

	req uint64
	run bool

	cell  string
	epoch uint64
	gone  <-chan struct{}
}

type holder struct {
	owner owner
	ctx   context.Context
	end   context.CancelCauseFunc

	held    int
	entries int
}

type place uint8

const (
	held place = iota
	lingering
	free
)

type entry struct {
	table  *Table
	id     uint64
	holder *holder
	ctx    context.Context
	end    context.CancelCauseFunc
	told   sync.Once

	place   place
	counted bool
	peer    *client.Conn
	pump    *pump
}

func (t *Table) take(o owner) (*entry, error) {
	t.mu.Lock()
	h, known := t.holders[o.cell][o]
	if !known {
		h = &holder{owner: o}
	}
	if err := t.refusal(h); err != nil {
		t.mu.Unlock()
		return nil, err
	}
	if !known {
		h.ctx, h.end = context.WithCancelCause(t.ctx)
		if t.holders[o.cell] == nil {
			t.holders[o.cell] = map[owner]*holder{}
		}
		t.holders[o.cell][o] = h
	}
	t.last++
	e := &entry{table: t, id: idBit | t.last, holder: h}
	e.ctx, e.end = context.WithCancelCause(h.ctx)
	t.entries[e.id] = e
	t.work.Add(1)
	h.entries++
	h.held++
	if o.cell == "" {
		t.held++
	}
	t.mu.Unlock()
	switch {
	case known:
	case o.cell != "":
		t.work.Go(func() {
			select {
			case <-o.gone:
				t.over(h, errObjectGone)
			case <-h.ctx.Done():
			}
		})
	case !t.Cells.OnEnd(o.req, func(bool) { t.over(h, errRequestOver) }):
		t.over(h, errRequestOver)
		e.gone()
		return nil, errRequestOver
	}
	return e, nil
}

func (t *Table) refusal(h *holder) error {
	switch object := h.owner.cell != ""; {
	case t.ctx.Err() != nil:
		return context.Cause(t.ctx)
	case object && h.held >= t.PerObject:
		return full(fmt.Sprintf("a Durable Object may hold at most %d TCP connections at once", t.PerObject))
	case h.owner.run && h.held >= t.PerObject:
		return full(fmt.Sprintf("a run of a workflow may hold at most %d TCP connections at once", t.PerObject))
	case !object && !h.owner.run && h.held >= PerRequest:
		return errRequestFull
	case !object && t.held >= t.Workers:
		return errNodeFull
	}
	return nil
}

func (t *Table) over(h *holder, why error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.drop(h)
	h.end(why)
}

func (t *Table) drop(h *holder) {
	same := t.holders[h.owner.cell]
	if same[h.owner] == h {
		delete(same, h.owner)
	}
	if len(same) == 0 {
		delete(t.holders, h.owner.cell)
	}
}

func (e *entry) count(ctx context.Context) error {
	cell := e.holder.owner.cell
	if cell == "" {
		return nil
	}
	e.setCounted(true)
	err := e.table.Core.WebSocketOpened(ctx, cell, e.id, core.WebSocketKindOutbound)
	if err != nil {
		e.setCounted(false)
	}
	return err
}

func (e *entry) setCounted(counted bool) {
	e.table.mu.Lock()
	defer e.table.mu.Unlock()
	e.counted = counted
}

func (e *entry) uncount() {
	e.told.Do(func() {
		e.table.mu.Lock()
		counted := e.counted
		e.table.mu.Unlock()
		if counted {
			e.table.Core.WebSocketClosed(e.holder.owner.cell, e.id)
		}
	})
}

func (e *entry) open(ctx context.Context, how func(context.Context) (*client.Conn, error)) (*client.Conn, error) {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	defer context.AfterFunc(e.ctx, func() { cancel(context.Cause(e.ctx)) })()
	peer, err := how(ctx)
	cause := context.Cause(e.ctx)
	if cause == nil {
		cause = context.Cause(ctx)
	}
	if err == nil && cause == nil {
		cause = e.stands(peer)
	}
	if cause == nil {
		return peer, err
	}
	if err == nil {
		peer.Abort()
	}
	return nil, cause
}

func (e *entry) stands(peer *client.Conn) error {
	e.table.mu.Lock()
	defer e.table.mu.Unlock()
	if e.ctx.Err() != nil {
		return context.Cause(e.ctx)
	}
	e.peer = peer
	return nil
}

func (e *entry) patience() time.Duration {
	if e.holder.owner.cell != "" {
		return 0
	}
	return ownerPatience
}

func (e *entry) carriedBy(p *pump) {
	e.table.mu.Lock()
	defer e.table.mu.Unlock()
	e.pump = p
}

func (e *entry) isCarriedBy(p *pump) bool {
	e.table.mu.Lock()
	defer e.table.mu.Unlock()
	return e.pump == p
}

func (t *Table) upgrade(o owner, id uint64) (*pump, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	e := t.entries[id]
	if e == nil || e.pump == nil || e.holder != t.holders[o.cell][o] {
		return nil, client.ErrClosed
	}
	p := e.pump
	switch {
	case e.place != held:
		return p, client.ErrClosed
	case p.peer.Secure():
		return nil, client.ErrSecure
	}
	e.pump = nil
	return p, nil
}

func (e *entry) release(p *pump) place {
	t := e.table
	t.mu.Lock()
	if e.pump != p {
		t.mu.Unlock()
		return held
	}
	if e.place == held {
		e.leave()
		if t.lingering < t.Workers {
			e.place = lingering
			t.lingering++
		}
	}
	now := e.place
	t.mu.Unlock()
	e.uncount()
	return now
}

func (e *entry) gone() {
	t, h := e.table, e.holder
	t.mu.Lock()
	e.leave()
	delete(t.entries, e.id)
	h.entries--
	if h.entries == 0 && h.owner.cell != "" {
		t.drop(h)
		h.end(nil)
	}
	t.mu.Unlock()
	e.end(nil)
	e.uncount()
	t.work.Done()
}

func (e *entry) leave() {
	switch e.place {
	case held:
		e.holder.held--
		if e.holder.owner.cell == "" {
			e.table.held--
		}
	case lingering:
		e.table.lingering--
	case free:
	}
	e.place = free
}
