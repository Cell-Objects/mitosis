package transport

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/place"
	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
	"github.com/Cell-Objects/mitosis-go/go/internal/logtier"
	"github.com/Cell-Objects/mitosis-go/go/internal/nodelog/wire"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/parts"
)

type Member struct {
	Node  string
	Addr  string
	Place place.ID
	Start uint64
}

type Reply struct {
	Confirmed bool
	Node      string
	End       uint64
}

type AttemptKind uint8

const (
	AttemptFailed AttemptKind = iota
	AttemptAnswered
	AttemptIncapable
)

type Attempt struct {
	Kind AttemptKind
	Resp wire.AppendResp
	Err  error
}

func Confirms(epoch, last uint64, resp wire.AppendResp) bool {
	return resp.OK || resp.Epoch == epoch && resp.End >= last
}

func (a *Attempt) confirms(req *wire.AppendReq) bool {
	return a.Kind == AttemptAnswered && Confirms(req.Epoch, lastSeq(req), a.Resp)
}

func lastSeq(req *wire.AppendReq) uint64 {
	if len(req.Entries) == 0 {
		return 0
	}
	return req.Entries[len(req.Entries)-1].Seq
}

func PostAppend(ctx context.Context, transport Transport, policy *logtier.EvictionPolicy, member Member, req *wire.AppendReq, log *slog.Logger) Attempt {
	started := time.Now()
	body := wire.EncodeAppend(req)
	encoding := time.Since(started)
	answer, err := transport.Post(ctx, Target{Node: member.Node, Addr: member.Addr, Place: member.Place}, AppendPath, body,
		millis(policy.BackstopMs+100))
	if err != nil {
		if incapable(err) {
			return Attempt{Kind: AttemptIncapable, Err: err}
		}
		return Attempt{Kind: AttemptFailed, Err: err}
	}
	log.Debug("append body encoded",
		"event", "log_append_encode", "encode_us", encoding.Microseconds(), "body_len", len(body))
	var resp wire.AppendResp
	if err := json.Unmarshal(answer, &resp); err != nil {
		return Attempt{Kind: AttemptIncapable, Err: err}
	}
	return Attempt{Kind: AttemptAnswered, Resp: resp}
}

type LaneConfig struct {
	Member    Member
	Transport Transport               `required:"carries the saves to the follower"`
	Policy    *logtier.EvictionPolicy `required:"says when the follower is too slow to keep"`
	Health    *Health                 `required:"remembers how the follower does"`
	HedgeMs   *uint64
	Window    *StreamWindow `optional:"the stream window is off (a setting): no watermark is counted"`
	Index     int
	Stream    bool
	Clock     Clock `required:"times the follower's answers"`
	Log       *slog.Logger
}

type Lane struct {
	LaneConfig
	jobs     queue[*job]
	attempts sync.WaitGroup
}

type job struct {
	req        *wire.AppendReq
	enqueuedMs uint64
	bytes      uint64
	reply      chan Reply
}

func NewLane(config LaneConfig) *Lane {
	parts.Must(config)
	return &Lane{LaneConfig: config, jobs: newQueue[*job]()}
}

func (l *Lane) Submit(req *wire.AppendReq) <-chan Reply {
	j := &job{req: req, reply: make(chan Reply, 1)}
	for at := range req.Entries {
		j.bytes += uint64(len(req.Entries[at].Bytes))
	}
	if l.Window != nil {
		l.Window.submitted(l.Index, j.bytes)
	}
	j.enqueuedMs = nowMs(l.Clock)
	if !l.jobs.push(j) {
		close(j.reply)
	}
	return j.reply
}

func (l *Lane) Close() { l.jobs.close() }

func (l *Lane) Run(ctx context.Context, stop <-chan struct{}) {
	ctx, cancel := context.WithCancel(ctx)
	defer func() {
		cancel()
		l.attempts.Wait()
		for _, j := range l.jobs.drain() {
			close(j.reply)
		}
	}()
	if l.Stream {
		(&streamLane{Lane: l, ctx: ctx, stop: stop}).run()
		return
	}
	for {
		j, ok := l.next(ctx, stop)
		if !ok {
			return
		}
		if !l.oneShot(ctx, stop, j) {
			close(j.reply)
			return
		}
	}
}

func (l *Lane) next(ctx context.Context, stop <-chan struct{}) (*job, bool) {
	for !stopped(ctx, stop) {
		j, state := l.jobs.pop()
		switch state {
		case popped:
			return j, true
		case finished:
			return nil, false
		case empty:
		}
		select {
		case <-ctx.Done():
		case <-stop:
		case <-l.jobs.ready:
		}
	}
	return nil, false
}

func stopped(ctx context.Context, stop <-chan struct{}) bool {
	return ctx.Err() != nil || isClosed(stop)
}

func isClosed(c <-chan struct{}) bool {
	select {
	case <-c:
		return true
	default:
		return false
	}
}

func (l *Lane) hedgeMs() uint64 {
	if l.HedgeMs != nil {
		return *l.HedgeMs
	}
	var deadline uint64
	now := nowMs(l.Clock)
	l.Health.With(func(h *logtier.FollowerHealth) { deadline = h.HedgeDeadlineMs(l.Policy, now) })
	return deadline
}

func (l *Lane) appendStarted(now uint64) {
	l.Health.With(func(h *logtier.FollowerHealth) { h.AppendStarted(l.Member.Node, now) })
}

func (l *Lane) resolve(j *job, started, writeMs uint64, attempt Attempt) {
	done := nowMs(l.Clock)
	rtt := sinceMs(done, started)
	l.Health.With(func(h *logtier.FollowerHealth) { h.AppendCompleted(l.Member.Node, done, rtt) })
	l.Log.Info("append round trip completed",
		"event", "log_append_rtt",
		"member", l.Member.Node,
		"entries", len(j.req.Entries),
		"lane_wait_ms", sinceMs(started, j.enqueuedMs),
		"rtt_ms", rtt,
		"write_ms", writeMs)
	var reply Reply
	if attempt.confirms(j.req) {
		reply = Reply{Confirmed: true, Node: l.Member.Node, End: attempt.Resp.End}
	}
	traceSettled(l.Member.Node, j.req, attempt, reply.Confirmed, rtt, sinceMs(started, j.enqueuedMs))
	if attempt.Kind == AttemptIncapable {
		l.Log.Warn("follower cannot serve log appends; quarantined from recruitment",
			"member", l.Member.Node, logline.Error(attempt.Err))
		l.Health.With(func(h *logtier.FollowerHealth) { h.AppendIncapable(l.Policy, l.Member.Node, done) })
	}
	if l.Window != nil {
		l.Window.answered(l.Index, j.bytes)
		if reply.Confirmed {
			if watermark, moved := l.Window.confirmed(l.Index, reply.End); moved {
				l.Log.Info("fleet watermark advanced",
					"event", "log_watermark_advance", "watermark", watermark, "member", l.Member.Node)
			}
		}
	}
	j.reply <- reply
}

func failed(text string) Attempt {
	return Attempt{Kind: AttemptFailed, Err: errors.New(text)}
}
