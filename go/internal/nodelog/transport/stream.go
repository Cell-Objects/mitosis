package transport

import (
	"context"
	"encoding/json"
	"io"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/nodelog/wire"
)

type inFlight struct {
	job                *job
	frame              []byte
	startedMs, writeMs uint64
	stallReported      bool
	headStartedMs      *uint64
	hedged             bool
}

type connection struct {
	io         io.ReadWriteCloser
	responses  queue[[]byte]
	readerDone chan struct{}
	release    func() bool
	answered   bool
}

func (c *connection) read() {
	defer close(c.readerDone)
	defer c.responses.close()
	for {
		frame, err := wire.ReadFrame(c.io)
		if err != nil || !c.responses.push(frame) {
			return
		}
	}
}

func (c *connection) retire() {
	c.release()
	c.responses.close()
	_ = c.io.Close()
	<-c.readerDone
}

type streamLane struct {
	*Lane
	ctx  context.Context
	stop <-chan struct{}

	conn     *connection
	inflight []*inFlight
	hedge    *pending
}

func (s *streamLane) run() {
	defer func() {
		s.retire()
		for _, entry := range s.inflight {
			if entry.job != nil {
				close(entry.job.reply)
			}
		}
	}()
	for {
		if s.conn == nil {
			if !s.connect() {
				return
			}
			continue
		}
		hedgeMs, hedgeAt := s.hedgeDeadline()
		s.reportStall()
		event := s.wait(hedgeAt)
		switch event.kind {
		case eventStopped:
			s.failAll()
			return
		case eventJobsClosed:
			return
		case eventJob:
			if !s.write(event.job) {
				s.reconnect()
			}
		case eventResponse:
			s.onResponse(event.response)
		case eventStreamClosed:
			s.reconnect()
		case eventHedgeFire:
			s.fireHedge(hedgeMs)
		case eventHedgeAnswer:
			attempt := s.hedge.result
			s.hedge = nil
			s.onHedgeAnswer(attempt)
		}
	}
}

func (s *streamLane) connect() bool {
	j, ok := s.next(s.ctx, s.stop)
	if !ok {
		return false
	}
	if err := s.dial(); err != nil {
		kind := AttemptFailed
		if incapable(err) {
			kind = AttemptIncapable
		}
		started := nowMs(s.Clock)
		s.appendStarted(started)
		s.resolve(j, started, 0, Attempt{Kind: kind, Err: err})
		return true
	}
	if !s.write(j) {
		entry := s.inflight[0]
		s.inflight = nil
		s.retire()
		s.appendStarted(entry.startedMs)
		s.resolve(j, entry.startedMs, sinceMs(nowMs(s.Clock), entry.startedMs), failed("append stream write failed"))
	}
	return true
}

func (s *streamLane) dial() error {
	stream, err := s.Transport.OpenStream(s.ctx, Target{Node: s.Member.Node, Addr: s.Member.Addr, Place: s.Member.Place}, StreamPath)
	if err != nil {
		return err
	}
	conn := &connection{io: stream, responses: newQueue[[]byte](), readerDone: make(chan struct{})}
	conn.release = context.AfterFunc(s.ctx, func() { _ = stream.Close() })
	go conn.read()
	s.conn = conn
	return nil
}

func (s *streamLane) retire() bool {
	if s.conn == nil {
		return false
	}
	conn := s.conn
	s.conn = nil
	conn.retire()
	return conn.answered
}

func (s *streamLane) write(j *job) bool {
	frame := wire.EncodeAppend(j.req)
	started := nowMs(s.Clock)
	err := wire.WriteFrame(s.conn.io, frame)
	s.inflight = append(s.inflight, &inFlight{
		job:       j,
		frame:     frame,
		startedMs: started,
		writeMs:   sinceMs(nowMs(s.Clock), started),
	})
	if err == nil {
		s.armHead()
	}
	return err == nil
}

func (s *streamLane) head() *inFlight {
	for _, entry := range s.inflight {
		if entry.job != nil {
			return entry
		}
	}
	return nil
}

func (s *streamLane) armHead() {
	if head := s.head(); head != nil && head.headStartedMs == nil {
		now := nowMs(s.Clock)
		head.headStartedMs = &now
		s.appendStarted(now)
	}
}

func (s *streamLane) hedgeDeadline() (ms uint64, at *uint64) {
	if s.hedge != nil {
		return 0, at
	}
	ms = s.hedgeMs()
	head := s.head()
	if ms == 0 || head == nil || head.hedged {
		return ms, at
	}
	if head.headStartedMs != nil {
		at = new(*head.headStartedMs + ms)
	}
	return ms, at
}

func (s *streamLane) reportStall() {
	head := s.head()
	if head == nil || head.stallReported {
		return
	}
	var started uint64
	ok := head.headStartedMs != nil
	if ok {
		started = *head.headStartedMs
	}
	age := sinceMs(nowMs(s.Clock), started)
	if !ok || age < s.Policy.BackstopMs/2 {
		return
	}
	head.stallReported = true
	s.Log.Warn("stream head outstanding past half the backstop",
		"event", "log_head_stall",
		"member", s.Member.Node,
		"age_ms", age,
		"queue_residency_ms", sinceMs(started, head.startedMs),
		"write_ms", head.writeMs,
		"entries", len(head.job.req.Entries),
		"bytes", len(head.frame),
		"queued", len(s.inflight))
}

type laneEventKind uint8

const (
	eventStopped laneEventKind = iota
	eventJob
	eventJobsClosed
	eventResponse
	eventStreamClosed
	eventHedgeFire
	eventHedgeAnswer
)

type laneEvent struct {
	kind     laneEventKind
	job      *job
	response []byte
}

func (s *streamLane) wait(hedgeAt *uint64) laneEvent {
	var deadline <-chan time.Time
	if hedgeAt != nil {
		fired, release := s.Clock.NewTimer(millis(sinceMs(*hedgeAt, nowMs(s.Clock))))
		defer release()
		deadline = fired
	}
	var hedged <-chan struct{}
	if s.hedge != nil {
		hedged = s.hedge.done
	}
	fired := false
	for {
		if stopped(s.ctx, s.stop) {
			return laneEvent{kind: eventStopped}
		}
		switch j, state := s.jobs.pop(); state {
		case popped:
			return laneEvent{kind: eventJob, job: j}
		case finished:
			return laneEvent{kind: eventJobsClosed}
		case empty:
		}
		switch response, state := s.conn.responses.pop(); state {
		case popped:
			return laneEvent{kind: eventResponse, response: response}
		case finished:
			return laneEvent{kind: eventStreamClosed}
		case empty:
		}
		if fired {
			return laneEvent{kind: eventHedgeFire}
		}
		if isClosed(hedged) {
			return laneEvent{kind: eventHedgeAnswer}
		}
		select {
		case <-s.ctx.Done():
		case <-s.stop:
		case <-s.jobs.ready:
		case <-s.conn.responses.ready:
		case <-deadline:
			fired = true
		case <-hedged:
		}
	}
}

func (s *streamLane) onResponse(payload []byte) {
	if len(s.inflight) == 0 {
		s.reconnect()
		return
	}
	entry := s.inflight[0]
	s.inflight = s.inflight[1:]
	s.conn.answered = true
	if entry.job == nil {
		s.armHead()
		return
	}
	var resp wire.AppendResp
	if err := json.Unmarshal(payload, &resp); err != nil {
		s.resolveEntry(entry, Attempt{Kind: AttemptFailed, Err: err})
		s.reconnect()
		return
	}
	s.resolveEntry(entry, Attempt{Kind: AttemptAnswered, Resp: resp})
	s.armHead()
}

func (s *streamLane) resolveEntry(entry *inFlight, attempt Attempt) {
	started := entry.startedMs
	if entry.headStartedMs != nil {
		started = *entry.headStartedMs
	}
	s.resolve(entry.job, started, entry.writeMs, attempt)
}

func (s *streamLane) fireHedge(hedgeMs uint64) {
	head := s.head()
	if head == nil || head.hedged {
		return
	}
	head.hedged = true
	s.Log.Info("stream head hedged after the deadline",
		"event", "log_append_hedge", "member", s.Member.Node, "hedge_ms", hedgeMs)
	s.hedge = s.post(s.ctx, head.job.req)
}

func (s *streamLane) onHedgeAnswer(attempt Attempt) {
	var entry *inFlight
	for _, candidate := range s.inflight {
		if candidate.hedged && candidate.job != nil {
			entry = candidate
			break
		}
	}
	if entry == nil || !attempt.confirms(entry.job.req) {
		s.armHead()
		return
	}
	answered := s.retire()
	s.resolveEntry(entry, attempt)
	entry.job = nil
	s.redial(answered)
}

func (s *streamLane) reconnect() { s.redial(s.retire()) }

func (s *streamLane) redial(replay bool) {
	if !replay {
		s.failAll()
		return
	}
	unresolved := make([]*inFlight, 0, len(s.inflight))
	for _, entry := range s.inflight {
		if entry.job != nil {
			entry.headStartedMs = nil
			unresolved = append(unresolved, entry)
		}
	}
	s.inflight = unresolved
	if s.dial() != nil {
		s.failAll()
		return
	}
	for _, entry := range s.inflight {
		if wire.WriteFrame(s.conn.io, entry.frame) != nil {
			s.retire()
			s.failAll()
			return
		}
	}
	s.armHead()
}

func (s *streamLane) failAll() {
	entries := s.inflight
	s.inflight = nil
	for _, entry := range entries {
		if entry.job != nil {
			s.resolve(entry.job, entry.startedMs, entry.writeMs, failed("append stream failed"))
		}
	}
}
