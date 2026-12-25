package transport

import (
	"context"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/nodelog/wire"
)

type pending struct {
	done   chan struct{}
	result Attempt
}

func (l *Lane) post(ctx context.Context, req *wire.AppendReq) *pending {
	p := &pending{done: make(chan struct{})}
	l.attempts.Go(func() {
		defer close(p.done)
		p.result = PostAppend(ctx, l.Transport, l.Policy, l.Member, req, l.Log)
	})
	return p
}

func (l *Lane) oneShot(ctx context.Context, stop <-chan struct{}, j *job) bool {
	started := nowMs(l.Clock)
	l.appendStarted(started)
	attempts, cancel := context.WithCancel(ctx)
	defer cancel()

	wait := func(a, b <-chan struct{}, timer <-chan time.Time) bool {
		select {
		case <-ctx.Done():
		case <-stop:
		case <-a:
		case <-b:
		case <-timer:
		}
		return !stopped(ctx, stop)
	}

	var deadline <-chan time.Time
	hedgeMs := l.hedgeMs()
	if hedgeMs > 0 {
		fired, release := l.Clock.NewTimer(millis(hedgeMs))
		defer release()
		deadline = fired
	}
	original := l.post(attempts, j.req)
	if !wait(original.done, nil, deadline) {
		return false
	}
	verdict := original
	if !isClosed(original.done) {
		l.Log.Info("append hedged after the deadline",
			"event", "log_append_hedge", "member", l.Member.Node, "entries", len(j.req.Entries), "hedge_ms", hedgeMs)
		hedged := l.post(attempts, j.req)
		if !wait(original.done, hedged.done, nil) {
			return false
		}
		confirmed := func(p *pending) bool { return isClosed(p.done) && p.result.confirms(j.req) }
		if !confirmed(original) && !confirmed(hedged) {
			if !wait(original.done, nil, nil) {
				return false
			}
			if !confirmed(original) && !wait(hedged.done, nil, nil) {
				return false
			}
		}
		if !confirmed(original) && confirmed(hedged) {
			verdict = hedged
		}
	}
	l.resolve(j, started, 0, verdict.result)
	return true
}
