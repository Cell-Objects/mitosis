package hub

import (
	"sync"
	"sync/atomic"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/line"
)

const frameCost = 64

type Frame struct {
	Text  bool
	Data  []byte
	Close *Close
}

type Close struct {
	Code   uint16
	Reason string
	Clean  bool
}

func (f Frame) cost() int {
	if f.Close != nil {
		return frameCost + len(f.Close.Reason)
	}
	return frameCost + len(f.Data)
}

type verdict uint8

const (
	held verdict = iota
	released
	refused
)

type segment struct {
	batch   *Batch
	frames  []Frame
	verdict verdict
}

type queue struct {
	limit  int
	share  *line.Share
	client atomic.Pointer[Conn]
	broken func()

	mu       sync.Mutex
	segments []*segment
	cost     int
	paid     int64
	pong     []byte
	hasPong  bool
	ended    bool
	changed  chan struct{}
	settled  chan struct{}
}

func newQueue(limit int, unread *line.Unfinished) *queue {
	q := &queue{limit: limit, changed: make(chan struct{}, 1), settled: make(chan struct{})}
	q.share = unread.Owing(q.resting, q.giveWay)
	return q
}

func (q *queue) resting() time.Duration {
	if client := q.client.Load(); client != nil {
		return client.resting()
	}
	return 0
}

func (q *queue) giveWay(error) {
	if client := q.client.Load(); client != nil {
		go func() {
			_ = client.Close()
			q.end()
		}()
	}
}

func (q *queue) oweLocked() int64 { return int64(max(0, q.cost-line.FreeBytes)) }

func (q *queue) takeLocked() error {
	owes := q.oweLocked()
	if owes <= q.paid {
		return nil
	}
	if err := q.share.Take(owes - q.paid); err != nil {
		return err
	}
	q.paid = owes
	return nil
}

func (q *queue) giveLocked() {
	if owes := q.oweLocked(); owes < q.paid {
		q.share.Give(q.paid - owes)
		q.paid = owes
	}
}

func (q *queue) emptyLocked() {
	q.segments, q.cost, q.paid, q.ended = nil, 0, 0, true
	q.share.End()
}

func (q *queue) wake() {
	select {
	case q.changed <- struct{}{}:
	default:
	}
}

func (q *queue) add(batch *Batch, frames ...Frame) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.ended {
		return false
	}
	defer q.wake()
	for _, frame := range frames {
		if q.cost >= q.limit {
			q.breakLocked(Close{Code: 1011, Reason: "the client does not read its messages"})
			return false
		}
		q.cost += frame.cost()
		if frame.Close == nil && q.takeLocked() != nil {
			q.breakLocked(Close{Code: 1013, Reason: "try again later: the node needs the room of what waits for clients that do not read"})
			return false
		}
		if last := len(q.segments) - 1; last >= 0 && q.segments[last].batch == batch {
			q.segments[last].frames = append(q.segments[last].frames, frame)
			continue
		}
		added := &segment{batch: batch, frames: []Frame{frame}}
		if batch == nil {
			added.verdict = released
		}
		q.segments = append(q.segments, added)
		if batch != nil {
			batch.segments = append(batch.segments, reservation{q, added})
		}
	}
	return true
}

func (q *queue) breakLocked(end Close) {
	q.emptyLocked()
	q.segments = []*segment{{frames: []Frame{{Close: &end}}, verdict: released}}
	if q.broken != nil {
		q.broken()
	}
	q.notifySettled()
}

func (q *queue) notifySettled() {
	close(q.settled)
	q.settled = make(chan struct{})
}

func (q *queue) settle(s *segment, v verdict) {
	q.mu.Lock()
	defer q.mu.Unlock()
	s.verdict = v
	q.trim()
	q.notifySettled()
	q.wake()
}

func (q *queue) trim() {
	for len(q.segments) > 0 {
		switch front := q.segments[0]; {
		case front.verdict == refused:
			q.breakLocked(Close{Code: 1011, Reason: "cellobjects could not prove the write behind this message durable"})
			return
		case front.verdict == held || len(front.frames) > 0:
			return
		}
		q.segments = q.segments[1:]
	}
}

func (q *queue) discard(s *segment) {
	q.mu.Lock()
	defer q.mu.Unlock()
	for _, frame := range s.frames {
		q.cost -= frame.cost()
	}
	q.giveLocked()
	s.frames, s.verdict = nil, released
	q.trim()
	q.notifySettled()
	q.wake()
}

func (q *queue) next() (op opcode, data []byte, end *Close, done func(), ok bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.hasPong {
		data, q.pong, q.hasPong = q.pong, nil, false
		return opPong, data, nil, func() {}, true
	}
	if len(q.segments) == 0 || q.segments[0].verdict != released {
		return 0, nil, nil, nil, false
	}
	frame := q.segments[0].frames[0]
	q.segments[0].frames[0] = Frame{}
	q.segments[0].frames = q.segments[0].frames[1:]
	q.trim()
	cost := frame.cost()
	done = func() {
		q.mu.Lock()
		q.cost = max(0, q.cost-cost)
		q.giveLocked()
		q.mu.Unlock()
	}
	switch {
	case frame.Close != nil:
		return opClose, closePayload(frame.Close.Code, frame.Close.Reason), frame.Close, done, true
	case frame.Text:
		return opText, frame.Data, nil, done, true
	}
	return opBinary, frame.Data, nil, done, true
}

func (q *queue) answerPing(data []byte) {
	q.mu.Lock()
	q.pong, q.hasPong = data, true
	q.mu.Unlock()
	q.wake()
}

func (q *queue) waiting() (bool, <-chan struct{}) {
	q.mu.Lock()
	defer q.mu.Unlock()
	for _, s := range q.segments {
		if s.verdict == held {
			return true, q.settled
		}
	}
	return false, nil
}

func (q *queue) end() {
	q.mu.Lock()
	q.emptyLocked()
	q.pong, q.hasPong = nil, false
	q.notifySettled()
	q.mu.Unlock()
}

type reservation struct {
	queue   *queue
	segment *segment
}

type Batch struct {
	mu       sync.Mutex
	done     bool
	segments []reservation
}

func (b *Batch) take() []reservation {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.done {
		return nil
	}
	b.done = true
	return b.segments
}

func (b *Batch) Release(err error) {
	v := released
	if err != nil {
		v = refused
	}
	for _, r := range b.take() {
		r.queue.settle(r.segment, v)
	}
}

func (b *Batch) Discard() {
	for _, r := range b.take() {
		r.queue.discard(r.segment)
	}
}
