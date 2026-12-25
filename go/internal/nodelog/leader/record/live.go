package record

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/place"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/records"
	"github.com/Cell-Objects/mitosis-go/go/internal/logtier"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
	"github.com/Cell-Objects/mitosis-go/go/internal/testhooks"
	"github.com/Cell-Objects/mitosis-go/go/internal/trace"
)

type Lease interface {
	SetOwnLog(log records.NodeLog) uint64
	OwnLog() (log records.NodeLog, ok bool)
	AppliedLog() (publication uint64, changed <-chan struct{})
	Renew()
	Closed() <-chan struct{}
}

type Timer func(d time.Duration) (fired <-chan time.Time, stop func() bool)

const writeTimeout = 10 * time.Second

var (
	errNotApplied = errors.New("no lease write carried the folded log within 10s; treating this session as fenced")
	errBackwards  = errors.New("the folded log may not go back")
	ErrLeaseGone  = errors.New("the lease writer is gone")
)

type Live struct {
	lease     Lease
	timer     Timer
	guard     chan struct{}
	quiescing bool
}

func NewLive(lease Lease, timer Timer) *Live {
	return &Live{lease: lease, timer: timer, guard: make(chan struct{}, 1)}
}

type Transition struct{ live *Live }

func (l *Live) Begin(ctx context.Context) (*Transition, error) {
	select {
	case l.guard <- struct{}{}:
		return &Transition{live: l}, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (t *Transition) End() { <-t.live.guard }

func (t *Transition) Running() bool { return !t.live.quiescing }

func (t *Transition) BeginQuiescing() bool {
	started := t.live.quiescing
	t.live.quiescing = true
	return !started
}

type Publication struct {
	Log              logtier.LogRecord
	MayHaveFleetAcks bool
}

func (t *Transition) Current() outcome.Read[Publication] {
	current, ok := t.live.lease.OwnLog()
	if !ok {
		return outcome.Absent[Publication]{}
	}
	log, err := fromWire(current)
	return outcome.FromLookup(Publication{Log: log, MayHaveFleetAcks: current.MayHaveFleetAcks}, true, err)
}

func (t *Transition) Publish(ctx context.Context, log logtier.LogRecord, mayHaveFleetAcks bool) (err error) {
	var places map[string]place.Seen
	if current, ok := t.live.lease.OwnLog(); ok && current.Epoch == log.Epoch {
		places = current.Places
	}
	return t.publish(ctx, log, mayHaveFleetAcks, places)
}

func (t *Transition) PublishEnsemble(ctx context.Context, log logtier.LogRecord, places map[string]place.Seen) error {
	return t.publish(ctx, log, false, places)
}

func (t *Transition) publish(ctx context.Context, log logtier.LogRecord, mayHaveFleetAcks bool, places map[string]place.Seen) (err error) {
	lease := t.live.lease
	next := toWire(log, mayHaveFleetAcks, places)
	if trace.NodeLog.On() {
		ctx2, sp := trace.NodeLog.Begin(ctx, "nodelog.record.publish", trace.In(next))
		ctx = ctx2
		defer func() { sp.End(trace.Err(err)) }()
	}
	if current, ok := lease.OwnLog(); ok && !follows(current, next) {
		if trace.NodeLog.On() {
			trace.NodeLog.Event(ctx, "nodelog.record.publish.refused", slog.String("reason", "the folded log may not go back"),
				slog.Any("current", current), slog.Any("next", next))
		}
		return errBackwards
	}
	activation := next.MayHaveFleetAcks
	if current, ok := lease.OwnLog(); ok && current.MayHaveFleetAcks && current.Epoch == next.Epoch {
		activation = false
	}
	publication := lease.SetOwnLog(next)
	lease.Renew()
	if activation {
		testhooks.Pause("activate.published", "", func() string { return fmt.Sprintf("log_epoch=%d", log.Epoch) })
	}
	fired, stop := t.live.timer(writeTimeout)
	defer stop()
	for timeout := false; ; {
		applied, changed := lease.AppliedLog()
		if applied >= publication {
			return nil
		}
		if timeout {
			return errNotApplied
		}
		select {
		case <-changed:
		case <-fired:
			timeout = true
		case <-lease.Closed():
			if applied, _ := lease.AppliedLog(); applied >= publication {
				return nil
			}
			return ErrLeaseGone
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func follows(current, next records.NodeLog) bool {
	if next.Epoch != current.Epoch {
		return next.Epoch > current.Epoch
	}
	sealed := func(log records.NodeLog) bool {
		state, ok := log.LogState()
		return ok && state == logtier.LogStateSealed
	}
	return (next.MayHaveFleetAcks || !current.MayHaveFleetAcks) && (!sealed(current) || sealed(next))
}

func (l *Live) Activate(ctx context.Context, expected logtier.LogRecord) (bool, error) {
	transition, err := l.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer transition.End()
	if !transition.Running() {
		return false, nil
	}
	publication, found, err := outcome.Get(transition.Current())
	current := publication.Log
	if err != nil || !found || !current.Equal(expected) {
		return false, err
	}
	if err := transition.Publish(ctx, expected, true); err != nil {
		return false, err
	}
	return true, nil
}
