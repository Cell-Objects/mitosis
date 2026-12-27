package conn

import (
	"context"
	"errors"
	"io"
	"maps"
	"slices"
	"time"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	"github.com/Cell-Objects/mitosis-go/go/internal/engine/wire"
)

const engineBit = 1 << 63

type Owner struct {
	Cell  string
	Epoch uint64
	ReqID uint64
}

func (o Owner) head() head { return head{o.Cell, o.Epoch, o.ReqID} }

var ErrTransferred = errors.New("stream was transferred to another reader")

var ErrTerminated = errors.New("stream already ended")

type Waiting uint8

const (
	WaitProducer Waiting = iota
	WaitCredit
	WaitData
	WaitReader
)

type StreamInfo struct {
	Handle    uint64
	Producing bool
	Owner     Owner
	Unowned   time.Time
	Accepted  bool
	Bytes     uint64
	Buffered  int64
	Progress  time.Time
	Waiting   Waiting
	Since     time.Time
}

type sendStream struct {
	c      *core
	handle uint64
	owner  Owner
	reader Owner
	length int64

	opened   bool
	accepted bool
	credit   int64
	seq      uint64
	sent     uint64
	out      queue[chunkOut]
	queued   int64
	ready    bool
	ended    bool
	terminal bool
	reset    bool
	err      error

	wake     chan struct{}
	gone     chan struct{}
	progress time.Time
	blocked  time.Time
	unowned  time.Time
	over     time.Time
	bound    bool

	readerWaits func(at uint64)
}

func (s *sendStream) unbind() {
	if s.bound {
		s.bound = false
		s.c.untaken.giveBack(1)
	}
}

func (s *recvStream) unbind() {
	if s.bound {
		s.bound = false
		s.c.boundRecvs--
	}
}

type chunkOut struct {
	buf    *buffer
	charge int64
	end    bool
}

type SendStream struct{ s *sendStream }

func (c *core) openStream(owner Owner, length int64) (*SendStream, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.err != nil {
		return nil, c.err
	}
	if !c.untaken.open(1) {
		return nil, &StreamError{Code: wire.StreamCode_STREAM_CODE_LIMIT, Message: "too many open streams", BeforeBody: true}
	}
	c.untaken.bytes++
	return c.announce(owner, length), nil
}

func (c *core) announce(owner Owner, length int64) *SendStream {
	c.lastSend++
	now := time.Now()
	s := &sendStream{
		c: c, handle: c.handleBit | c.lastSend, owner: owner, reader: owner, length: length,
		wake: make(chan struct{}, 1), gone: make(chan struct{}), progress: now, bound: true,
	}
	c.sends[s.handle] = s
	open := &wire.StreamOpen{}
	if length >= 0 {
		open.Length = proto.Uint64(uint64(length))
	}
	c.pushControl(frame{
		buf:  encodeStream(owner.head(), s.handle, frameOpen, open),
		sent: func() { s.opened = true; s.schedule() },
	})
	return &SendStream{s}
}

func (s *sendStream) schedule() {
	if s.opened && !s.ready && s.out.len() > 0 {
		s.ready = true
		s.c.readySends.push(s)
		s.c.kick()
	}
}

func (s *sendStream) nextFrame() *buffer {
	s.ready = false
	if s.out.len() == 0 {
		return nil
	}
	next := s.out.pop()
	if next.end {
		s.terminal, s.over = true, time.Now()
		s.unbind()
		return next.buf
	}
	s.queued -= next.charge
	s.c.unsent.release(next.charge)
	s.progress = time.Now()
	s.schedule()
	return next.buf
}

func notify(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}

func (s *sendStream) stop(err error) {
	if s.err == nil {
		s.err = err
	}
	for s.out.len() > 0 {
		if next := s.out.pop(); !next.end {
			s.c.unsent.release(next.charge)
		}
	}
	s.queued = 0
	notify(s.wake)
}

func (s *sendStream) left() {
	select {
	case <-s.gone:
	default:
		close(s.gone)
	}
}

func (s *sendStream) failLocked(err error) {
	s.stop(err)
	s.left()
}

func (s *sendStream) resetLocked(code wire.StreamCode, text string, err error) {
	if s.terminal || s.reset || s.c.err != nil {
		return
	}
	s.reset = true
	s.stop(err)
	s.c.pushControl(frame{
		buf: encodeStream(head{}, s.handle, frameReset, &wire.StreamReset{Code: code, Message: cleanText(text)}),
		sent: func() {
			s.terminal, s.over = true, time.Now()
			s.unbind()
		},
	})
}

func (c *core) wait(ctx context.Context, wake chan struct{}) error {
	c.mu.Unlock()
	defer c.mu.Lock()
	select {
	case <-wake:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-c.failed:
		return nil
	}
}

func (w *SendStream) Handle() uint64 { return w.s.handle }

func (w *SendStream) Gone() <-chan struct{} { return w.s.gone }

func (w *SendStream) Err() error {
	w.s.c.mu.Lock()
	defer w.s.c.mu.Unlock()
	return w.s.err
}

func (w *SendStream) Reader() Owner {
	w.s.c.mu.Lock()
	defer w.s.c.mu.Unlock()
	return w.s.reader
}

func (w *SendStream) Taken(ctx context.Context) error {
	s, c := w.s, w.s.c
	c.mu.Lock()
	defer c.mu.Unlock()
	for s.err == nil && s.bound {
		if err := c.wait(ctx, s.wake); err != nil {
			return err
		}
	}
	return s.err
}

func (w *SendStream) OnReaderWaits(f func(at uint64)) {
	c := w.s.c
	c.mu.Lock()
	defer c.mu.Unlock()
	w.s.readerWaits = f
}

func (w *SendStream) Write(ctx context.Context, p []byte) (int, error) {
	return w.WriteHeld(ctx, p, nil)
}

func (w *SendStream) WriteHeld(ctx context.Context, p []byte, ticket *wire.Ticket) (int, error) {
	if len(p) == 0 && ticket != nil {
		return 0, errors.New("a ticket needs bytes to hold")
	}
	s, c := w.s, w.s.c
	done := 0
	c.mu.Lock()
	defer c.mu.Unlock()
	for done < len(p) {
		rest := int64(len(p) - done)
		need := min(rest+ChunkOverhead, c.lim.StreamFloor/2)
		for s.err == nil && !s.ended && s.credit < need {
			if s.blocked.IsZero() {
				s.blocked = time.Now()
			}
			if err := c.wait(ctx, s.wake); err != nil {
				s.blocked = time.Time{}
				return done, err
			}
		}
		s.blocked = time.Time{}
		if err := s.writable(); err != nil {
			return done, err
		}
		n := min(rest, MaxChunk, s.credit-ChunkOverhead)
		if s.length >= 0 && s.sent+uint64(n) > uint64(s.length) {
			err := &StreamError{Code: wire.StreamCode_STREAM_CODE_LENGTH_MISMATCH, Message: "more bytes than declared", BeforeBody: s.sent == 0}
			s.resetLocked(err.Code, err.Message, err)
			return done, err
		}
		charge := n + ChunkOverhead
		s.credit -= charge
		if err := c.acquire(ctx, &c.unsent, charge, "", nil); err != nil {
			s.credit += charge
			return done, err
		}
		seq := s.seq
		c.mu.Unlock()
		b, err := encodeData(s.handle, seq, p[done:done+int(n)], ticket)
		c.mu.Lock()
		if err == nil {
			err = s.writable()
		}
		if err != nil {
			c.unsent.release(charge)
			return done, err
		}
		ticket = nil
		s.seq++
		s.sent += uint64(n)
		s.queued += charge
		s.out.push(chunkOut{buf: b, charge: charge})
		s.schedule()
		done += int(n)
	}
	return done, s.writable()
}

func (s *sendStream) writable() error {
	if s.err != nil {
		return s.err
	}
	if s.ended {
		return ErrTerminated
	}
	return nil
}

func (w *SendStream) End() error { return w.EndHeld(nil) }

func (w *SendStream) EndHeld(ticket *wire.Ticket) error {
	s, c := w.s, w.s.c
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := s.writable(); err != nil {
		return err
	}
	if s.length >= 0 && s.sent != uint64(s.length) {
		err := &StreamError{Code: wire.StreamCode_STREAM_CODE_LENGTH_MISMATCH, Message: "fewer bytes than declared", BeforeBody: s.sent == 0}
		s.resetLocked(err.Code, err.Message, err)
		return err
	}
	s.last(encodeStream(head{}, s.handle, frameEnd, &wire.StreamEnd{Ticket: ticket}))
	return nil
}

func (s *sendStream) last(buf *buffer) {
	s.ended = true
	s.out.push(chunkOut{buf: buf, end: true})
	s.schedule()
}

func (w *SendStream) Reset(code wire.StreamCode, text string) {
	c := w.s.c
	c.mu.Lock()
	defer c.mu.Unlock()
	w.s.resetLocked(code, text, &StreamError{Code: code, Message: text, BeforeBody: w.s.sent == 0})
}

func (w *SendStream) ResetAfter(code wire.StreamCode, text string) {
	s, c := w.s, w.s.c
	c.mu.Lock()
	defer c.mu.Unlock()
	if s.writable() != nil {
		return
	}
	s.last(encodeStream(head{}, s.handle, frameReset, &wire.StreamReset{Code: code, Message: cleanText(text)}))
}

type recvStream struct {
	c      *core
	handle uint64
	owner  Owner
	length int64

	claimed  bool
	accepted bool
	gen      int
	window   int64
	credit   int64
	seq      uint64
	received uint64
	buf      queue[*Chunk]
	buffered int64
	held     int64
	owed     int64
	granting bool
	moving   bool
	tells    bool
	waits    bool
	told     uint64
	hasTold  bool

	cancelled bool
	terminal  bool
	endErr    error
	err       error
	finished  bool

	why    *StreamError
	broken chan struct{}

	wake     chan struct{}
	progress time.Time
	waiting  time.Time
	full     time.Time
	unowned  time.Time
	bound    bool
}

type Chunk struct {
	Data   []byte
	Ticket *wire.Ticket

	s        *recvStream
	buf      *buffer
	charge   int64
	released bool
}

type RecvStream struct {
	s   *recvStream
	gen int
}

func (c *core) claim(handle uint64, owner Owner) (*RecvStream, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.err != nil {
		return nil, c.err
	}
	s := c.recvs[handle]
	if s == nil || s.claimed || s.owner != owner {
		return nil, ErrNoStream
	}
	s.claimed = true
	s.accept()
	return &RecvStream{s: s}, nil
}

func (c *core) refuse(handle uint64, owner Owner, code wire.StreamCode) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.err != nil {
		return c.err
	}
	s := c.recvs[handle]
	if s == nil || s.claimed || s.owner != owner {
		return ErrNoStream
	}
	s.claimed = true
	s.cancel(code, "")
	return nil
}

func (r *RecvStream) Handle() uint64 { return r.s.handle }

func (r *RecvStream) Length() int64 { return r.s.length }

func (r *RecvStream) Accept() {
	r.s.c.mu.Lock()
	defer r.s.c.mu.Unlock()
	if r.gen == r.s.gen {
		r.s.accept()
	}
}

func (s *recvStream) accept() {
	if s.accepted || s.cancelled || s.c.err != nil {
		return
	}
	s.accepted = true
	s.unbind()
	if !s.terminal {
		s.window, s.owed = s.c.lim.StreamFloor, s.c.lim.StreamFloor
		s.grant()
	}
}

func (s *recvStream) grant() {
	if s.granting {
		return
	}
	s.granting = true
	s.c.pushControl(frame{build: func() *buffer {
		s.granting = false
		n := s.owed
		waits := s.waits && s.buf.len() == 0 && (!s.tells || s.empty())
		s.waits = false
		if s.terminal || s.cancelled || n == 0 && !waits {
			return nil
		}
		s.owed = 0
		s.credit += n
		credit := &wire.StreamCredit{Bytes: uint32(n)}
		if waits {
			credit.ReaderWaitsAt = proto.Uint64(s.received)
			s.told, s.hasTold = s.received, true
		}
		return encodeStream(head{}, s.handle, frameCredit, credit)
	}})
}

func (s *recvStream) empty() bool {
	return !s.waiting.IsZero() && s.buf.len() == 0 && s.held == 0
}

func (s *recvStream) tellWaits() {
	if s.c.handleBit != engineBit && !s.tells || !s.accepted || s.waits {
		return
	}
	if s.hasTold && s.told == s.received {
		return
	}
	s.waits = true
	s.grant()
}

func (r *RecvStream) TellWaits() {
	s, c := r.s, r.s.c
	c.mu.Lock()
	defer c.mu.Unlock()
	if r.gen != s.gen {
		return
	}
	s.tells = true
	if s.empty() {
		s.tellWaits()
	}
}

func (r *RecvStream) Next(ctx context.Context) (*Chunk, error) {
	s, c := r.s, r.s.c
	c.mu.Lock()
	defer c.mu.Unlock()
	if r.gen == s.gen {
		s.accept()
	}
	defer func() {
		if r.gen == s.gen {
			s.waiting = time.Time{}
		}
	}()
	for {
		switch {
		case r.gen != s.gen:
			return nil, ErrTransferred
		case s.err != nil:
			return nil, s.err
		case s.buf.len() > 0:
			k := s.buf.pop()
			s.buffered -= k.charge
			s.held += k.charge
			s.progress = time.Now()
			s.full = s.progress
			return k, nil
		case s.terminal:
			s.finish()
			return nil, s.endErr
		}
		if s.waiting.IsZero() {
			s.waiting = time.Now()
		}
		s.tellWaits()
		if err := c.wait(ctx, s.wake); err != nil {
			return nil, err
		}
	}
}

func (k *Chunk) Release() {
	s, c := k.s, k.s.c
	c.mu.Lock()
	defer c.mu.Unlock()
	if k.released {
		return
	}
	k.released = true
	s.held -= k.charge
	s.drop(k)
	if c.err == nil && !s.cancelled && !s.terminal {
		s.owed += k.charge
		s.resize()
		if s.owed >= s.window/2 {
			s.grant()
		}
		if s.tells && s.empty() {
			s.tellWaits()
		}
	}
	s.finish()
}

func (s *recvStream) drop(k *Chunk) {
	s.c.buffered -= k.charge
	k.Data = nil
	if k.buf != nil {
		k.buf.free()
		k.buf = nil
	}
}

func (s *recvStream) resize() {
	c := s.c
	if s.owed < s.window/2 {
		return
	}
	if c.poolShort && c.pool >= c.lim.StreamPool/4 {
		c.poolShort = false
	}
	heldUp := s.credit < c.lim.StreamFloor/2 && !s.granting
	if grow := min(s.window, c.lim.StreamWindow-s.window); heldUp && grow > 0 && !c.poolShort {
		if c.pool >= grow {
			c.pool -= grow
			s.window += grow
			s.owed += grow
			return
		}
		c.poolShort = true
	}
	if c.poolShort {
		back := min(s.owed, s.window-c.lim.StreamFloor)
		c.pool += back
		s.window -= back
		s.owed -= back
	}
}

func (s *recvStream) finish() {
	if s.finished || !s.claimed || !s.terminal || s.buffered > 0 || s.held > 0 || s.c.err != nil {
		return
	}
	s.finished = true
	if s.window > s.c.lim.StreamFloor {
		s.c.pool += s.window - s.c.lim.StreamFloor
	}
	s.c.pushControl(frame{
		buf:  encodeStream(head{}, s.handle, frameDone, &wire.StreamDone{}),
		sent: func() { s.unbind(); delete(s.c.recvs, s.handle); s.c.settled() },
	})
}

func (s *recvStream) abandon(err error) {
	if s.err == nil {
		s.err = err
	}
	for s.buf.len() > 0 {
		k := s.buf.pop()
		k.released = true
		s.buffered -= k.charge
		s.drop(k)
	}
	notify(s.wake)
}

func (s *recvStream) failLocked(err error) {
	s.broke(&StreamError{Code: wire.StreamCode_STREAM_CODE_DISCONNECTED, Message: err.Error()})
	s.abandon(err)
}

func (s *recvStream) broke(why *StreamError) {
	if s.why != nil || s.cancelled || s.finished {
		return
	}
	s.why = why
	if s.broken != nil {
		close(s.broken)
	}
}

func (r *RecvStream) Broken() <-chan struct{} {
	s, c := r.s, r.s.c
	c.mu.Lock()
	defer c.mu.Unlock()
	if s.broken == nil {
		s.broken = make(chan struct{})
		if s.why != nil {
			close(s.broken)
		}
	}
	return s.broken
}

func (r *RecvStream) Why() *StreamError {
	r.s.c.mu.Lock()
	defer r.s.c.mu.Unlock()
	return r.s.why
}

func (r *RecvStream) Cancel(code wire.StreamCode) { r.CancelWith(code, "") }

func (r *RecvStream) CancelWith(code wire.StreamCode, text string) {
	r.s.c.mu.Lock()
	defer r.s.c.mu.Unlock()
	if r.gen == r.s.gen {
		r.s.cancel(code, text)
	}
}

func (s *recvStream) cancel(code wire.StreamCode, text string) {
	if s.cancelled || s.finished || s.c.err != nil {
		return
	}
	s.cancelled = true
	s.unbind()
	s.abandon(&StreamError{Code: code, Message: text})
	if !s.terminal {
		s.c.pushControl(frame{
			buf: encodeStream(head{}, s.handle, frameCancel, &wire.StreamCancel{Code: code, Message: cleanText(text)}),
		})
	}
	s.finish()
}

func (r *RecvStream) Transfer(to Owner) (*RecvStream, error) {
	s, c := r.s, r.s.c
	c.mu.Lock()
	defer c.mu.Unlock()
	if r.gen != s.gen {
		return nil, ErrTransferred
	}
	if s.err != nil {
		return nil, s.err
	}
	if len(to.Cell) > maxCell {
		return nil, errors.New("cell name too long")
	}
	s.gen++
	s.disown(to)
	close(s.wake)
	s.wake = make(chan struct{}, 1)
	s.waiting = time.Time{}
	if s.tells {
		s.tells, s.waits = false, false
	}
	return &RecvStream{s, s.gen}, nil
}

func (s *recvStream) disown(to Owner) {
	s.owner, s.unowned = to, time.Time{}
	if to == (Owner{}) {
		s.unowned = time.Now()
	}
	if s.moving || s.terminal || s.cancelled {
		return
	}
	s.moving = true
	s.c.pushControl(frame{build: func() *buffer {
		s.moving = false
		if s.finished {
			return nil
		}
		return encodeStream(head{}, s.handle, frameTransfer,
			&wire.StreamTransfer{Cell: s.owner.Cell, Epoch: s.owner.Epoch, ReqId: s.owner.ReqID})
	}})
}

func (c *core) releaseOwner(owner Owner) {
	if owner == (Owner{}) {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, s := range c.recvs {
		if s.owner == owner {
			s.disown(Owner{})
		}
	}
	for _, s := range c.sends {
		if s.owner == owner {
			s.owner, s.unowned = Owner{}, time.Now()
		}
	}
}

func (c *core) endStreams(code wire.StreamCode, handles []uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(handles) == 0 {
		handles = append(slices.Collect(maps.Keys(c.sends)), slices.Collect(maps.Keys(c.recvs))...)
	}
	for _, h := range handles {
		if s := c.sends[h]; s != nil {
			s.resetLocked(code, "", &StreamError{Code: code, BeforeBody: s.sent == 0})
			s.left()
		}
		if s := c.recvs[h]; s != nil {
			s.claimed = true
			s.broke(&StreamError{Code: code})
			s.cancel(code, "")
		}
	}
}

func (c *core) receiveStream(b *buffer, e envelope) error {
	var handle uint64
	var kind protowire.Number
	var body []byte
	err := fields(e.body, func(num protowire.Number, scalar uint64, raw []byte, typ protowire.Type) error {
		switch {
		case num == streamHandleNum && typ == protowire.VarintType && handle == 0:
			handle = scalar
		case num >= frameOpen && num <= frameDone && typ == protowire.BytesType && kind == 0:
			kind, body = num, raw
		default:
			return violation("malformed stream frame")
		}
		return nil
	})
	if err != nil {
		return err
	}
	if handle == 0 || kind == 0 {
		return violation("stream frame without a handle or a kind")
	}
	if kind != frameData && len(b.b) > maxStreamControl {
		return violation("stream control frame of %d bytes", len(b.b))
	}
	fromProducer := kind == frameOpen || kind == frameData || kind == frameEnd || kind == frameReset
	if ours := handle&engineBit == c.handleBit; ours == fromProducer {
		return violation("stream frame kind %d from the wrong side", kind)
	}

	if kind == frameData {
		return c.receiveData(b, handle, body)
	}
	var m proto.Message
	switch kind {
	case frameOpen:
		m = &wire.StreamOpen{}
	case frameCredit:
		m = &wire.StreamCredit{}
	case frameEnd:
		m = &wire.StreamEnd{}
	case frameReset:
		m = &wire.StreamReset{}
	case frameCancel:
		m = &wire.StreamCancel{}
	case frameTransfer:
		m = &wire.StreamTransfer{}
	case frameDone:
		m = &wire.StreamDone{}
	}
	if err := decode(body, m); err != nil {
		return err
	}
	b.free()

	told, err := c.streamControl(handle, e.head, fromProducer, m)
	told()
	return err
}

func nothingToTell() {}

func (c *core) streamControl(handle uint64, h head, fromProducer bool, m proto.Message) (told func(), err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.err != nil {
		return nothingToTell, c.err
	}
	if open, ok := m.(*wire.StreamOpen); ok {
		return nothingToTell, c.receiveOpen(handle, h, open)
	}
	if fromProducer {
		s := c.recvs[handle]
		if s == nil || s.terminal {
			return nothingToTell, violation("frame for a stream that is not open")
		}
		s.end(m)
		return nothingToTell, nil
	}
	s := c.sends[handle]
	if s == nil {
		return nothingToTell, violation("frame for a stream that is not open")
	}
	if err := s.control(m); err != nil {
		return nothingToTell, err
	}
	credit, ok := m.(*wire.StreamCredit)
	if !ok || credit.ReaderWaitsAt == nil || s.readerWaits == nil {
		return nothingToTell, nil
	}
	hook, at := s.readerWaits, credit.GetReaderWaitsAt()
	return func() { hook(at) }, nil
}

func (c *core) receiveOpen(handle uint64, h head, m *wire.StreamOpen) error {
	n := handle &^ uint64(engineBit)
	if n <= c.lastRecv {
		return violation("stream handle is reused")
	}
	if c.boundRecvs >= c.lim.Streams {
		return violation("too many streams")
	}
	if c.allowed != nil && !c.allowed(h.cell) {
		return violation("stream for a cell this peer does not have")
	}
	c.lastRecv = n
	length := int64(-1)
	if m.Length != nil {
		if length = int64(m.GetLength()); length < 0 {
			return violation("stream length out of range")
		}
	}
	now := time.Now()
	c.recvs[handle] = &recvStream{
		c: c, handle: handle, owner: Owner{h.cell, h.epoch, h.reqID}, length: length,
		wake: make(chan struct{}, 1), progress: now, full: now, bound: true,
	}
	c.boundRecvs++
	return nil
}

func (c *core) receiveData(b *buffer, handle uint64, body []byte) error {
	var (
		seq     uint64
		data    []byte
		ticket  []byte
		hasData bool
	)
	err := fields(body, func(num protowire.Number, scalar uint64, raw []byte, typ protowire.Type) error {
		switch {
		case num == dataSeq && typ == protowire.VarintType:
			seq = scalar
		case num == dataInline && typ == protowire.BytesType && !hasData:
			data, hasData = raw, true
		case num == dataTicket && typ == protowire.BytesType && ticket == nil:
			ticket = raw
		default:
			return violation("malformed stream data")
		}
		return nil
	})
	if err != nil {
		return err
	}
	if len(data) == 0 || len(data) > MaxChunk || len(b.b)-len(data) > ChunkOverhead {
		return violation("stream chunk of %d bytes in a frame of %d", len(data), len(b.b))
	}
	var held *wire.Ticket
	if ticket != nil {
		held = &wire.Ticket{}
		if err := decode(ticket, held); err != nil {
			return err
		}
	}
	k := &Chunk{Data: data, Ticket: held, buf: b, charge: int64(len(data)) + ChunkOverhead}

	c.mu.Lock()
	defer c.mu.Unlock()
	if c.err != nil {
		return c.err
	}
	s := c.recvs[handle]
	switch {
	case s == nil || s.terminal:
		return violation("data for a stream that is not open")
	case k.charge > s.credit:
		return violation("stream data beyond its window")
	case seq != s.seq:
		return violation("stream chunk %d arrived as number %d", seq, s.seq)
	}
	s.credit -= k.charge
	s.seq++
	s.received += uint64(len(data))
	if s.cancelled {
		b.free()
		return nil
	}
	if s.length >= 0 && s.received > uint64(s.length) {
		b.free()
		s.mismatch("more bytes than declared")
		return nil
	}
	s.file(k)
	return nil
}

func (s *recvStream) file(k *Chunk) {
	k.s = s
	s.progress = time.Now()
	if s.buf.len() == 0 {
		s.full = s.progress
	}
	s.buf.push(k)
	s.buffered += k.charge
	s.c.buffered += k.charge
	notify(s.wake)
}

func (s *recvStream) mismatch(text string) {
	why := &StreamError{Code: wire.StreamCode_STREAM_CODE_LENGTH_MISMATCH, Message: text, Remote: true}
	s.broke(why)
	s.cancel(why.Code, "")
	s.err = why
}

func (s *recvStream) end(m proto.Message) {
	s.terminal = true
	s.unbind()
	if s.endErr = io.EOF; s.length >= 0 && s.received != uint64(s.length) {
		s.endErr = &StreamError{Code: wire.StreamCode_STREAM_CODE_LENGTH_MISMATCH, Message: "fewer bytes than declared", Remote: true}
	}
	if end, ok := m.(*wire.StreamEnd); ok && (end.GetTicket() != nil || s.tells) && s.endErr == io.EOF && !s.cancelled {
		s.file(&Chunk{Ticket: end.GetTicket(), charge: ChunkOverhead})
	}
	if reset, ok := m.(*wire.StreamReset); ok {
		s.endErr = &StreamError{Code: reset.GetCode(), Message: cleanText(reset.GetMessage()), Remote: true}
	}
	if why, ok := errors.AsType[*StreamError](s.endErr); ok {
		s.broke(why)
	}
	notify(s.wake)
	if s.cancelled {
		s.finish()
	}
}

func (s *sendStream) control(m proto.Message) error {
	c := s.c
	switch m := m.(type) {
	case *wire.StreamCredit:
		n := int64(m.GetBytes())
		if n == 0 && m.ReaderWaitsAt == nil || s.credit+n > maxCredit {
			return violation("stream credit of %d bytes", n)
		}
		if n > 0 {
			s.accepted = true
			s.unbind()
			s.credit += n
			notify(s.wake)
		}
	case *wire.StreamTransfer:
		to := Owner{m.GetCell(), m.GetEpoch(), m.GetReqId()}
		if len(to.Cell) > maxCell || c.allowed != nil && to != (Owner{}) && !c.allowed(to.Cell) {
			return violation("stream transferred to a cell this peer does not have")
		}
		s.reader = to
	case *wire.StreamCancel:
		err := &StreamError{Code: m.GetCode(), Message: cleanText(m.GetMessage()), Remote: true, BeforeBody: s.sent == 0}
		s.resetLocked(wire.StreamCode_STREAM_CODE_CANCELLED, "", err)
		s.left()
	case *wire.StreamDone:
		if !s.terminal {
			return violation("stream done before it ended")
		}
		s.unbind()
		delete(c.sends, s.handle)
		s.left()
		c.settled()
	}
	return nil
}

func (c *core) streams() []StreamInfo {
	c.mu.Lock()
	defer c.mu.Unlock()
	list := make([]StreamInfo, 0, len(c.sends)+len(c.recvs))
	for _, s := range c.sends {
		i := StreamInfo{
			Handle: s.handle, Producing: true, Owner: s.owner, Unowned: s.unowned, Accepted: s.accepted,
			Bytes: s.sent, Buffered: s.queued, Progress: s.progress, Since: s.progress,
		}
		switch {
		case !s.blocked.IsZero():
			i.Waiting, i.Since = WaitCredit, s.blocked
		case s.terminal:
			i.Waiting = WaitReader
		}
		list = append(list, i)
	}
	for _, s := range c.recvs {
		i := StreamInfo{
			Handle: s.handle, Owner: s.owner, Unowned: s.unowned, Accepted: s.accepted,
			Bytes: s.received, Buffered: s.buffered + s.held, Progress: s.progress,
			Waiting: WaitReader, Since: s.full,
		}
		if !s.waiting.IsZero() && s.buf.len() == 0 && s.credit >= c.lim.StreamFloor/2 {
			i.Waiting, i.Since = WaitData, s.waiting
		}
		list = append(list, i)
	}
	return list
}
