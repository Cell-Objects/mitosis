package cellcall

import (
	"context"
	"errors"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/policy/routing"
)

const (
	firstWait = 10 * time.Millisecond
	maxWait   = 250 * time.Millisecond
)

type retryAction uint8

const (
	retryStop retryAction = iota
	retryNow
	retryAfterWait
)

type routeRetry struct {
	dispatcher routing.Dispatcher
	route      Route
	seen       bool
	blocked    bool
	limit      time.Duration
	deadline   time.Time
	next       time.Duration
	notRun     int
}

func newRouteRetry(limit time.Duration) *routeRetry {
	return &routeRetry{limit: limit, next: firstWait}
}

func (r *routeRetry) observe(route Route) bool {
	if !r.seen || r.route.Node != route.Node || r.route.Epoch != route.Epoch {
		r.dispatcher, r.seen, r.blocked, r.next = routing.Dispatcher{}, true, false, firstWait
	}
	r.route = route
	return r.blocked
}

func (r *routeRetry) failed(attempt routing.Attempt) retryAction {
	if attempt == routing.AttemptAmbiguous || !r.dispatcher.Redispatch(attempt) {
		return retryStop
	}
	if attempt == routing.AttemptNotOwner {
		r.blocked = true
		return retryAfterWait
	}
	return retryNow
}

func (r *routeRetry) startsOver(err error, streamed bool) bool {
	return !streamed && errors.Is(err, ErrNotRun) && r.cutThere()
}

func (r *routeRetry) cutThere() bool {
	if r.notRun >= maxNotRun {
		return false
	}
	r.notRun++
	r.deadline = time.Time{}
	return true
}

func (r *routeRetry) wait(ctx context.Context) (ok bool, err error) {
	if r.deadline.IsZero() {
		r.deadline = time.Now().Add(r.limit)
	}
	remaining := time.Until(r.deadline)
	if remaining <= 0 {
		return false, nil
	}
	pause := min(remaining, r.next)
	r.next = min(2*r.next, maxWait)
	return true, sleep(ctx, pause)
}

func sleep(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return context.Cause(ctx)
	}
}
