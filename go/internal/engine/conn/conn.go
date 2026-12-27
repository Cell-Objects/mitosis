package conn

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"net"
	"slices"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/Cell-Objects/mitosis-go/go/internal/engine/lifecycle"
	"github.com/Cell-Objects/mitosis-go/go/internal/engine/wire"
)

type message interface {
	proto.Message
	GetSeq() uint64
	GetCell() string
	GetEpoch() uint64
	GetReqId() uint64
	GetOp() uint64
}

type core struct {
	lim       Limits
	sock      net.Conn
	in, out   *kinds
	handleBit uint64
	newIn     func() message
	newOut    func() message
	handler   func(context.Context, message)
	serve     func(*inboundOp, message) (work func())
	valid     func([]byte) *Refusal
	check     func(message) *Refusal
	invalid   func(message, *Refusal)
	streamsOf func(proto.Message) []uint64
	ended     func(head)
	orphan    func(message)
	allowed   func(cell string) bool
	trace     func(sent bool, payload []byte)
	heldHook  func(cell string, bytes int64)
	held      uint64

	base     context.Context
	stopBase context.CancelCauseFunc
	failed   chan struct{}
	done     chan struct{}
	io       sync.WaitGroup
	lanes    sync.WaitGroup
	wake     chan struct{}

	mu      sync.Mutex
	err     error
	closing bool
	busyAt  time.Time

	control  queue[frame]
	lanesOut map[string]*laneOut
	window   gate
	ops      gate
	apps     gate
	lastOp   uint64
	pending  map[uint64]*pendingOp
	lives    map[uint64]*life

	lanesIn   map[string]*laneIn
	inWindow  int64
	inOps     map[uint64]*inboundOp
	inOpBytes int64
	lastInOp  uint64
	returns   []*laneIn
	returnSum int64
	returning bool
	active    int
	idle      []chan *laneIn

	sends      map[uint64]*sendStream
	recvs      map[uint64]*recvStream
	lastSend   uint64
	lastRecv   uint64
	readySends queue[*sendStream]
	unsent     gate
	pool       int64
	poolShort  bool
	buffered   int64

	untaken    gate
	boundRecvs int
}

type frame struct {
	buf     *buffer
	message bool
	sent    func()
	build   func() *buffer
}

type pendingOp struct {
	op    uint64
	field int
	head
	bytes int64
	lane  *laneOut
	done  func(message, error)
	life  *life
}

type life struct {
	lifecycle.Life
	head        head
	application bool
	opened      *lifecycle.Scope
}

func retires(field int, cell string) bool {
	if cell == "" && (field == fieldWsIn || field == fieldWsClosed) {
		return false
	}
	return field >= 17 && field <= 19 || field >= 50 && field <= 55
}

type inboundOp struct {
	op    uint64
	field int
	head
	bytes    int64
	lane     *laneIn
	cancel   context.CancelCauseFunc
	ctx      context.Context
	aborted  bool
	replying bool
}

type laneOut struct {
	window gate
	ops    gate
	apps   gate
}

type laneIn struct {
	cell       string
	queue      queue[delivery]
	running    bool
	used, owed int64
	ops        int
	opBytes    int64
}

type delivery struct {
	buf    *buffer
	charge int64
	op     *pendingOp
	in     *inboundOp
	err    error
}

type queue[T any] struct {
	items []T
	first int
}

func (q *queue[T]) len() int { return len(q.items) - q.first }

func (q *queue[T]) push(v T) { q.items = append(q.items, v) }

func (q *queue[T]) pop() T {
	var zero T
	v := q.items[q.first]
	q.items[q.first] = zero
	q.first++
	if q.first == len(q.items) {
		q.items, q.first = q.items[:0], 0
		if cap(q.items) > 1024 {
			q.items = nil
		}
	} else if q.first > 64 && q.first > len(q.items)/2 {
		n := copy(q.items, q.items[q.first:])
		clear(q.items[n:])
		q.items, q.first = q.items[:n], 0
	}
	return v
}

func (c *core) start() {
	c.base, c.stopBase = context.WithCancelCause(context.Background())
	c.failed, c.done = make(chan struct{}), make(chan struct{})
	c.wake = make(chan struct{}, 1)
	c.lanesOut, c.lanesIn = map[string]*laneOut{}, map[string]*laneIn{}
	c.pending, c.inOps, c.lives = map[uint64]*pendingOp{}, map[uint64]*inboundOp{}, map[uint64]*life{}
	c.sends, c.recvs = map[uint64]*sendStream{}, map[uint64]*recvStream{}
	c.window = gate{maxN: math.MaxInt, maxBytes: c.lim.ConnWindow}
	c.ops = gate{maxN: c.lim.ConnOps, maxBytes: c.lim.ConnOpBytes}
	c.apps = c.lim.appsOf(c.ops, c.lim.ConnSpare)
	c.unsent = gate{maxN: math.MaxInt, maxBytes: c.lim.UnsentData}
	c.untaken = gate{maxN: math.MaxInt, maxBytes: int64(c.lim.Streams), whole: true}
	c.pool = c.lim.StreamPool
	c.io.Add(2)
	go c.read()
	go c.write()
}

func (c *core) failLocked(err error) {
	if c.err != nil {
		return
	}
	c.err = err
	close(c.failed)
	c.stopBase(err)
	_ = c.sock.Close()
	c.control = queue[frame]{}
	c.readySends = queue[*sendStream]{}
	for _, s := range c.sends {
		s.failLocked(err)
	}
	for _, s := range c.recvs {
		s.failLocked(err)
	}
	clear(c.sends)
	clear(c.recvs)
	c.idle = nil
	for _, op := range slices.Sorted(maps.Keys(c.pending)) {
		p := c.pending[op]
		c.deliver(p.cell, delivery{op: p, err: err})
	}
	clear(c.pending)
	lives := c.lives
	c.lives = map[uint64]*life{}
	go func() {
		c.io.Wait()
		c.lanes.Wait()
		for _, l := range lives {
			if l.Retired() {
				c.end(l, err)
			}
		}
		close(c.done)
	}()
}

func (c *core) fail(err error) {
	c.mu.Lock()
	c.failLocked(err)
	c.mu.Unlock()
}

func (c *core) kick() {
	select {
	case c.wake <- struct{}{}:
	default:
	}
}

func (c *core) pushControl(f frame) {
	c.control.push(f)
	c.kick()
}

const stopGrace = 250 * time.Millisecond

func (c *core) quietForStop(now time.Time) bool {
	if !c.ops.idle() || !c.apps.idle() || len(c.inOps) != 0 || c.active != 0 || c.control.len() != 0 || !c.window.idle() {
		return false
	}
	for _, l := range c.lanesOut {
		if len(l.window.waiters) > 0 || len(l.ops.waiters) > 0 || len(l.apps.waiters) > 0 {
			return false
		}
	}
	idle := func(t time.Time) bool {
		if c.busyAt.After(t) {
			t = c.busyAt
		}
		return now.Sub(t) >= stopGrace
	}
	quiet := true
	for _, s := range c.recvs {
		switch {
		case s.cancelled:
		case !s.claimed && idle(s.progress):
			s.claimed = true
			s.cancel(wire.StreamCode_STREAM_CODE_CLOSED, "")
		default:
			quiet = false
		}
	}
	for _, s := range c.sends {
		switch {
		case s.terminal && (s.reset || idle(s.over)):
		case s.terminal || s.reset:
			quiet = false
		case (!s.accepted || !s.blocked.IsZero()) && idle(s.progress) && idle(s.blocked):
			err := &StreamError{Code: wire.StreamCode_STREAM_CODE_CLOSED, Message: "the connection is closing", BeforeBody: s.sent == 0}
			s.resetLocked(err.Code, err.Message, err)
			s.left()
			quiet = false
		default:
			quiet = false
		}
	}
	return quiet && c.control.len() == 0
}

func (c *core) settled() {
	if c.closing {
		c.kick()
	}
}

func (c *core) laneFor(cell string) *laneOut {
	l := c.lanesOut[cell]
	if l == nil {
		l = &laneOut{
			window: gate{maxN: math.MaxInt, maxBytes: c.lim.LaneWindow},
			ops:    gate{maxN: c.lim.LaneOps, maxBytes: c.lim.LaneOpBytes},
		}
		l.apps = c.lim.appsOf(l.ops, c.lim.LaneSpare)
		c.lanesOut[cell] = l
	}
	return l
}

func (c *core) dropLane(cell string) {
	if l := c.lanesOut[cell]; l != nil && l.apps.idle() && l.ops.idle() && l.window.bytes == 0 && len(l.window.waiters) == 0 {
		delete(c.lanesOut, cell)
	}
}

func (c *core) acquireWindow(ctx context.Context, l *laneOut, charge int64) error {
	if err := c.acquire(ctx, &l.window, charge, "", nil); err != nil {
		return err
	}
	if err := c.acquire(ctx, &c.window, charge, "", nil); err != nil {
		l.window.release(charge)
		return err
	}
	l.window.n--
	c.window.n--
	c.busyAt = time.Now()
	return nil
}

func kindOf(m message) int {
	r := m.ProtoReflect()
	f := r.WhichOneof(r.Descriptor().Oneofs().ByName("msg"))
	if f == nil {
		return 0
	}
	return int(f.Number())
}

func headOf(m message) head { return head{m.GetCell(), m.GetEpoch(), m.GetReqId()} }

func (c *core) outgoing(m message, want class, h head) (field, size int, err error) {
	field = kindOf(m)
	if c.out[field].class != want {
		return 0, 0, fmt.Errorf("engine message kind %d cannot be sent this way", field)
	}
	if m.GetSeq() != 0 || m.GetOp() != 0 {
		return 0, 0, errors.New("the connection sets seq and op")
	}
	if len(m.GetCell()) > maxCell {
		return 0, 0, errors.New("cell name too long")
	}
	if size = payloadSize(m, h, want != event); size > c.out[field].limit {
		return 0, 0, ErrTooLarge
	}
	return field, size, nil
}

func (c *core) encodeUnlocked(m message, h head, withOp bool, size int) (*buffer, error) {
	c.mu.Unlock()
	b, err := encodeMessage(m, h, withOp, size)
	c.mu.Lock()
	if c.err != nil {
		return nil, c.err
	}
	return b, err
}

func (c *core) releaseWindow(l *laneOut, charge int64) {
	c.window.giveBack(charge)
	l.window.giveBack(charge)
}

func (c *core) acquirePlace(ctx context.Context, l *laneOut, cell string, application bool, charge int64, line *Line) error {
	gates := []*gate{&l.ops, &c.ops}
	if application {
		gates = []*gate{&l.apps, &c.apps, &l.ops, &c.ops}
	}
	for i, g := range gates {
		if err := c.acquire(ctx, g, charge, cell, line); err != nil {
			for _, taken := range gates[:i] {
				taken.release(charge)
			}
			return err
		}
	}
	return nil
}

func (c *core) releasePlace(l *laneOut, application bool, charge int64) {
	l.ops.release(charge)
	c.ops.release(charge)
	if application {
		l.apps.release(charge)
		c.apps.release(charge)
	}
}

type Upload struct {
	Length int64
	Name   func(handle uint64) `required:"puts the stream's handle into the message"`
	stream *SendStream         `optional:"the message waits for its room, or was not sent"`
}

func (u *Upload) Stream() *SendStream { return u.stream }

func nameLongest(uploads []*Upload) {
	for _, u := range uploads {
		u.Name(math.MaxUint64)
	}
}

func (c *core) request(ctx context.Context, m message, opened *lifecycle.Scope, line *Line, uploads []*Upload, cut func() error, done func(message, error)) (op uint64, err error) {
	if len(uploads) > 0 {
		if opened == nil {
			opened = new(lifecycle.Scope)
		}
		opened.Own("the streams that the request names", func(error) { c.resetUploads(uploads, "the request is over") })
		nameLongest(uploads)
	}
	defer func() {
		if err != nil && opened != nil {
			opened.End(err)
		}
	}()
	field, size, err := c.outgoing(m, request, head{})
	if err != nil {
		return 0, err
	}
	place := int64(size) + MessageOverhead
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closing {
		return 0, ErrClosed
	}
	cell := m.GetCell()
	l := c.laneFor(cell)
	defer c.dropLane(cell)
	application := c.out == toEngine && retires(field, cell)
	if err := c.acquirePlace(ctx, l, cell, application, place, line); err != nil {
		return 0, err
	}
	b, charge, err := c.encodeInWindow(ctx, m, request, head{}, size, uploads)
	if err == nil && cut != nil {
		if err = cut(); err != nil {
			c.releaseWindow(l, charge)
		}
	}
	if err != nil {
		c.releasePlace(l, application, place)
		return 0, err
	}
	c.lastOp++
	p := &pendingOp{op: c.lastOp, field: field, head: headOf(m), bytes: place, lane: l, done: done}
	p.life = &life{head: p.head, application: application, opened: opened}
	c.pending[p.op] = p
	if p.life.application {
		c.lives[p.reqID] = p.life
	}
	b.stampOp(p.op)
	c.pushControl(frame{buf: b, message: true})
	return p.op, nil
}

func (c *core) send(ctx context.Context, m message) error {
	field, size, err := c.outgoing(m, event, head{})
	if err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if exempt(field) {
		b, err := c.encodeUnlocked(m, head{}, false, size)
		if err == nil {
			c.pushControl(frame{buf: b, message: true})
		}
		return err
	}
	b, _, err := c.encodeInWindow(ctx, m, event, head{}, size, nil)
	if err == nil {
		c.pushControl(frame{buf: b, message: true})
	}
	return err
}

func (c *core) encodeInWindow(ctx context.Context, m message, kind class, h head, size int, uploads []*Upload) (b *buffer, charge int64, err error) {
	owner := h
	if owner == (head{}) {
		owner = headOf(m)
	}
	charge = int64(size) + MessageOverhead
	l := c.laneFor(owner.cell)
	defer c.dropLane(owner.cell)
	if err := c.acquireWindow(ctx, l, charge); err != nil {
		return nil, 0, err
	}
	if err = c.openUploads(ctx, owner, uploads); err == nil && len(uploads) > 0 {
		_, size, err = c.outgoing(m, kind, h)
		c.releaseWindow(l, charge-int64(size)-MessageOverhead)
		charge = int64(size) + MessageOverhead
	}
	if err == nil {
		b, err = c.encodeUnlocked(m, h, kind != event, size)
	}
	if err != nil {
		c.releaseWindow(l, charge)
		return nil, 0, err
	}
	return b, charge, nil
}

func (c *core) openUploads(ctx context.Context, owner head, uploads []*Upload) error {
	if len(uploads) == 0 {
		return nil
	}
	if len(uploads) > c.lim.Streams {
		return errors.New("a message names more streams than there may be")
	}
	if err := c.acquire(ctx, &c.untaken, int64(len(uploads)), "", nil); err != nil {
		return err
	}
	c.untaken.n--
	for _, u := range uploads {
		u.stream = c.announce(Owner{Cell: owner.cell, Epoch: owner.epoch, ReqID: owner.reqID}, u.Length)
		u.Name(u.stream.Handle())
	}
	return nil
}

func (c *core) reply(ctx context.Context, req, m message, uploads []*Upload) (err error) {
	if headOf(m) != (head{}) {
		return errors.New("a reply takes its cell, epoch and request id from the request")
	}
	nameLongest(uploads)
	defer func() {
		if err != nil {
			c.resetUploads(uploads, "nobody took the answer")
		}
	}()
	c.mu.Lock()
	defer c.mu.Unlock()
	in := c.inOps[req.GetOp()]
	if c.err != nil {
		return c.err
	} else if in == nil || in.replying {
		return ErrNoRequest
	}
	field, size, err := c.outgoing(m, reply, in.head)
	if err != nil {
		return err
	} else if field != in.field {
		return fmt.Errorf("reply kind %d does not answer request kind %d", field, in.field)
	}
	in.replying = true
	b, _, err := c.encodeInWindow(ctx, m, reply, in.head, size, uploads)
	if err != nil {
		in.replying = false
		return err
	}
	b.stampOp(in.op)
	delete(c.inOps, in.op)
	c.busyAt = time.Now()
	in.lane.ops--
	in.lane.opBytes -= in.bytes
	c.inOpBytes -= in.bytes
	c.dropLaneIn(in.lane)
	in.cancel(nil)
	c.pushControl(frame{buf: b, message: true})
	c.settled()
	return nil
}

const overrun = MaxFrame + MessageOverhead

func exempt(field int) bool { return field == fieldAbort || field == fieldCancelEgress }

const (
	fieldWsIn         = 54
	fieldWsClosed     = 55
	fieldAbort        = 56
	fieldCancelEgress = 83
	fieldRetired      = 91
)

func (c *core) read() {
	defer c.io.Done()
	r := bufio.NewReaderSize(c.sock, 64<<10)
	for seq := uint64(1); ; seq++ {
		b, err := readFrame(r)
		if err == nil {
			err = c.receive(b, seq)
		} else if broken := (*ProtocolError)(nil); !errors.As(err, &broken) {
			err = fmt.Errorf("%w: %v", ErrPeerGone, err)
		}
		if err != nil {
			c.fail(err)
			return
		}
	}
}

func (c *core) receive(b *buffer, seq uint64) error {
	if c.trace != nil {
		c.trace(false, b.b)
	}
	e, err := scan(b.b, c.in)
	if err != nil {
		return err
	}
	if e.seq != seq {
		return violation("frame %d arrived as number %d", e.seq, seq)
	}
	switch e.field {
	case fieldStream:
		return c.receiveStream(b, e)
	case fieldLaneCredit:
		err := c.receiveLaneCredit(e.body)
		b.free()
		return err
	}
	charge := int64(len(b.b)) + MessageOverhead
	d := delivery{buf: b, charge: charge}

	c.mu.Lock()
	defer c.mu.Unlock()
	if c.err != nil {
		return c.err
	}
	k := c.in[e.field]
	if (k.class == event) != (e.op == 0) {
		return violation("message kind %d with op %d", e.field, e.op)
	}
	if k.class == reply {
		p := c.pending[e.op]
		if p == nil || p.field != e.field || p.head != e.head {
			return violation("reply kind %d answers no request", e.field)
		}
		delete(c.pending, e.op)
		c.busyAt = time.Now()
		c.releasePlace(p.lane, p.life.application, p.bytes)
		c.dropLane(p.cell)
		d.op = p
	} else if c.allowed != nil && !c.allowed(e.cell) {
		return violation("message for a cell this peer does not have")
	}

	l := c.lanesIn[e.cell]
	if l == nil {
		l = &laneIn{cell: e.cell}
		c.lanesIn[e.cell] = l
	}
	if exempt(e.field) {
		known, err := c.abort(e)
		if !known || err != nil {
			c.dropLaneIn(l)
			b.free()
			return err
		}
		d.charge = 0
	} else {
		l.used += charge
		c.inWindow += charge
		if l.used >= c.lim.LaneWindow+overrun || c.inWindow >= c.lim.ConnWindow+overrun {
			return violation("message beyond the lane window")
		}
	}
	if k.class == request {
		if e.op <= c.lastInOp {
			return violation("op %d is reused", e.op)
		}
		if l.ops >= c.lim.LaneOps || l.opBytes+charge >= c.lim.LaneOpBytes+overrun ||
			len(c.inOps) >= c.lim.ConnOps || c.inOpBytes+charge >= c.lim.ConnOpBytes+overrun {
			return violation("too many unanswered requests")
		}
		c.lastInOp = e.op
		d.in = &inboundOp{op: e.op, field: e.field, head: e.head, bytes: charge, lane: l}
		d.in.ctx, d.in.cancel = context.WithCancelCause(c.base)
		c.inOps[e.op] = d.in
		l.ops++
		l.opBytes += charge
		c.inOpBytes += charge
	}
	c.deliver(e.cell, d)
	return nil
}

func (c *core) abort(e envelope) (bool, error) {
	cancel := func(in *inboundOp, reason wire.AbortReason) {
		if reason != wire.AbortReason_ABORT_REASON_DISCONNECTED {
			in.cancel(&AbortedError{Reason: reason})
		}
	}
	if e.field == fieldCancelEgress {
		var m wire.CancelEgress
		if decode(e.body, &m) != nil {
			return false, violation("malformed CancelEgress")
		}
		in := c.inOps[m.GetTargetOp()]
		if in == nil && m.GetTargetOp() <= c.lastInOp {
			return false, nil
		}
		if in == nil || in.aborted || in.head != e.head {
			return false, violation("CancelEgress for op %d is invalid", m.GetTargetOp())
		}
		in.aborted = true
		reason := wire.AbortReason_ABORT_REASON_CALLER_ABORTED
		if m.GetCallerGone() {
			reason = wire.AbortReason_ABORT_REASON_DISCONNECTED
		}
		in.cancel(&AbortedError{Reason: reason})
		return true, nil
	}
	var m wire.Abort
	if decode(e.body, &m) != nil {
		return false, violation("malformed Abort")
	}
	if m.Target == nil {
		if m.GetReason() != wire.AbortReason_ABORT_REASON_SHUTTING_DOWN {
			return false, violation("Abort without a target")
		}
		return true, nil
	}
	if id := m.GetTargetReqId(); id != 0 {
		for _, in := range c.inOps {
			if in.reqID == id && in.cell == e.cell {
				cancel(in, m.GetReason())
			}
		}
	} else if in := c.inOps[m.GetTargetOp()]; in != nil {
		cancel(in, m.GetReason())
	}
	return true, nil
}

type AbortedError struct{ Reason wire.AbortReason }

func (e *AbortedError) Error() string { return "aborted by the peer: " + e.Reason.String() }

func (c *core) receiveLaneCredit(body []byte) error {
	var m wire.LaneCredit
	if err := decode(body, &m); err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, r := range m.GetLanes() {
		l := c.lanesOut[r.GetCell()]
		n := r.GetBytes()
		if l == nil || n == 0 || n > uint64(l.window.bytes) {
			return violation("lane credit for more than was sent")
		}
		l.window.giveBack(int64(n))
		c.window.giveBack(int64(n))
		c.dropLane(r.GetCell())
	}
	return nil
}

func (c *core) deliver(cell string, d delivery) {
	l := c.lanesIn[cell]
	if l == nil {
		l = &laneIn{cell: cell}
		c.lanesIn[cell] = l
	}
	l.queue.push(d)
	if !l.running {
		l.running = true
		c.active++
		if last := len(c.idle) - 1; last >= 0 {
			c.idle[last] <- l
			c.idle = c.idle[:last]
			return
		}
		c.lanes.Add(1)
		go c.runLanes(l)
	}
}

func (c *core) runLanes(l *laneIn) {
	defer c.lanes.Done()
	next := make(chan *laneIn, 1)
	for {
		c.runLane(l)
		c.mu.Lock()
		if c.err != nil || len(c.idle) >= idleLanes {
			c.mu.Unlock()
			return
		}
		c.idle = append(c.idle, next)
		c.mu.Unlock()
		select {
		case l = <-next:
		case <-c.failed:
			select {
			case l = <-next:
			default:
				return
			}
		}
	}
}

func (c *core) runLane(l *laneIn) {
	c.mu.Lock()
	for l.queue.len() > 0 {
		d := l.queue.pop()
		c.mu.Unlock()
		c.handle(d)
		c.mu.Lock()
		c.owe(l, d.charge)
	}
	l.running = false
	c.active--
	c.busyAt = time.Now()
	c.dropLaneIn(l)
	c.settled()
	c.mu.Unlock()
}

func (c *core) dropLaneIn(l *laneIn) {
	if !l.running && l.used == 0 && l.ops == 0 && l.queue.len() == 0 {
		delete(c.lanesIn, l.cell)
	}
}

func (c *core) handle(d delivery) {
	if d.buf == nil {
		c.finish(d.op, nil, d.err)
		return
	}
	m := c.newIn()
	err := decode(d.buf.b, m)
	var refused *Refusal
	if err == nil && c.valid != nil {
		refused = c.valid(d.buf.b)
	}
	d.buf.free()
	if err != nil {
		c.fail(err)
		if d.op != nil {
			c.finish(d.op, nil, err)
		}
		return
	}
	if refused == nil && c.check != nil {
		refused = c.check(m)
	}
	if refused != nil && c.invalid != nil {
		defer c.invalid(m, refused)
	}
	switch {
	case d.op != nil && refused != nil:
		c.finish(d.op, m, refused)
	case d.op != nil:
		c.finish(d.op, m, nil)
	case d.in != nil && refused != nil:
		go func() {
			_ = c.reply(context.Background(), m, c.refusal(m, refused.Kind, refused.Text), nil)
			c.refuseStreams(m, wire.StreamCode_STREAM_CODE_REFUSED)
		}()
	case d.in != nil && c.serve != nil:
		go c.serve(d.in, m)()
	case d.in != nil:
		c.handler(d.in.ctx, m)
	case refused != nil:
		c.refuseStreams(m, wire.StreamCode_STREAM_CODE_REFUSED)
		c.retired(m)
	default:
		c.handler(c.base, m)
		c.retired(m)
	}
}

func (c *core) finish(p *pendingOp, m message, why error) {
	if m != nil && why != nil {
		c.refuseStreams(m, wire.StreamCode_STREAM_CODE_REFUSED)
	}
	if !p.life.application {
		p.done(m, why)
		c.end(p.life, why)
		return
	}
	if m != nil {
		failure := replyError(m)
		c.mu.Lock()
		over := p.life.Replied(failure == nil || !wire.NotAdmitted(failure.GetKind()))
		if over && c.lives[p.reqID] == p.life {
			delete(c.lives, p.reqID)
		}
		c.mu.Unlock()
		if over {
			c.end(p.life, why)
		}
	}
	p.done(m, why)
}

func (c *core) retired(m message) {
	if c.in != fromEngine || kindOf(m) != fieldRetired {
		return
	}
	c.mu.Lock()
	l := c.lives[m.GetReqId()]
	over := l != nil && l.head == headOf(m) && l.Retired()
	if over {
		delete(c.lives, m.GetReqId())
	}
	c.mu.Unlock()
	if over {
		c.end(l, nil)
	}
}

func (c *core) end(l *life, why error) {
	if l.opened != nil {
		l.opened.End(why)
	}
	if c.ended != nil && l.application {
		c.ended(l.head)
	}
}

func (c *core) owe(l *laneIn, charge int64) {
	if charge == 0 || c.err != nil {
		return
	}
	if l.owed == 0 {
		c.returns = append(c.returns, l)
	}
	l.owed += charge
	c.returnSum += charge
	due := l.owed >= c.lim.LaneWindow/2 || len(c.returns) >= creditLanes || c.returnSum >= c.lim.ConnWindow/4
	if due && !c.returning {
		c.returning = true
		c.pushControl(frame{build: c.buildLaneCredit})
	}
}

func (c *core) buildLaneCredit() *buffer {
	c.returning = false
	lanes := c.returns
	if len(lanes) > 1024 {
		lanes = lanes[:1024]
		c.returning = true
		c.pushControl(frame{build: c.buildLaneCredit})
	}
	m := &wire.LaneCredit{}
	for _, l := range lanes {
		m.Lanes = append(m.Lanes, &wire.LaneReturn{Cell: l.cell, Bytes: uint64(l.owed)})
		l.used -= l.owed
		c.inWindow -= l.owed
		c.returnSum -= l.owed
		l.owed = 0
		c.dropLaneIn(l)
	}
	c.returns = append(c.returns[:0:0], c.returns[len(lanes):]...)
	return encodeLaneCredit(m)
}

func (c *core) write() {
	defer c.io.Done()
	var (
		seq     uint64
		scratch = make([]byte, 0, 64<<10)
		batch   []*buffer
		out     net.Buffers
	)
	for {
		c.mu.Lock()
		batch = c.nextBatch(batch[:0])
		if len(batch) == 0 && c.err == nil && c.closing && c.quietForStop(time.Now()) {
			c.failLocked(ErrClosed)
		}
		err := c.err
		c.mu.Unlock()
		if err != nil {
			return
		}
		if len(batch) == 0 {
			select {
			case <-c.wake:
			case <-c.failed:
				return
			}
			continue
		}
		scratch, out = scratch[:0], out[:0]
		from := 0
		cut := func() {
			if len(scratch) > from {
				out = append(out, scratch[from:])
				from = len(scratch)
			}
		}
		for _, b := range batch {
			seq++
			b.stamp(seq)
			if c.trace != nil {
				c.trace(true, b.b[headerLen:])
			}
			if len(b.b) <= 4<<10 && len(scratch)+len(b.b) <= cap(scratch) {
				scratch = append(scratch, b.b...)
			} else {
				cut()
				out = append(out, b.b)
			}
		}
		cut()
		bufs := out
		if _, err := bufs.WriteTo(c.sock); err != nil {
			c.fail(fmt.Errorf("%w: %v", ErrPeerGone, err))
			return
		}
		clear(out)
		for i, b := range batch {
			b.free()
			batch[i] = nil
		}
	}
}

func (c *core) nextBatch(batch []*buffer) []*buffer {
	if c.err != nil {
		return batch
	}
	for size := 0; size < controlBatch && c.control.len() > 0; {
		f := c.control.pop()
		b := f.buf
		if f.build != nil {
			b = f.build()
		}
		if f.sent != nil {
			f.sent()
		}
		if f.message {
			c.busyAt = time.Now()
		}
		if b != nil {
			size += len(b.b)
			batch = append(batch, b)
		}
	}
	for size := 0; size < dataBatch && c.readySends.len() > 0; {
		s := c.readySends.pop()
		if b := s.nextFrame(); b != nil {
			size += len(b.b)
			batch = append(batch, b)
		}
	}
	return batch
}

func (c *core) close() error {
	c.fail(ErrClosed)
	c.io.Wait()
	return nil
}

func (c *core) shutdown(ctx context.Context) error {
	c.mu.Lock()
	c.closing = true
	c.mu.Unlock()
	c.kick()
	look := time.NewTicker(stopGrace / 5)
	defer look.Stop()
	var err error
wait:
	for {
		select {
		case <-look.C:
			c.kick()
			continue
		case <-c.failed:
		case <-ctx.Done():
			c.mu.Lock()
			err = fmt.Errorf("%w: the connection did not go quiet: pending=%d in_ops=%d sends=%d recvs=%d active=%d control=%d window=%d",
				ctx.Err(), len(c.pending), len(c.inOps), len(c.sends), len(c.recvs), c.active, c.control.len(), c.window.n)
			c.mu.Unlock()
		}
		break wait
	}
	_ = c.close()
	c.mu.Lock()
	defer c.mu.Unlock()
	if err == nil && !errors.Is(c.err, ErrClosed) {
		err = c.err
	}
	return err
}
