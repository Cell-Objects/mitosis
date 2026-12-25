package actor

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/alarm"
	"github.com/Cell-Objects/mitosis-go/go/internal/alarm/fleetclock"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/arith"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
)

type SystemEnv struct {
	stopwatch func() float64
	started   float64
	last      atomic.Uint64
	wall      atomic.Pointer[func() uint64]
	tasks     sync.WaitGroup
}

func NewEnv() *SystemEnv { return newEnvOn(alarm.StopwatchMs) }

func newEnvOn(stopwatch func() float64) *SystemEnv {
	return &SystemEnv{stopwatch: stopwatch, started: stopwatch()}
}

func (e *SystemEnv) SetWall(wall func() uint64) { e.wall.Store(&wall) }

func (e *SystemEnv) WallMs() uint64 {
	if wall := e.wall.Load(); wall != nil {
		return (*wall)()
	}
	return uint64(max(fleetclock.Now().UnixMilli(), 0))
}

func (e *SystemEnv) MonoMs() uint64 {
	now := uint64(max(e.stopwatch()-e.started+0.001, 0))
	for {
		last := e.last.Load()
		if now <= last {
			return last
		}
		if e.last.CompareAndSwap(last, now) {
			return now
		}
	}
}

const sleepRecheckMs = 60_000

func timerFor(leftMs uint64) time.Duration {
	return duration(uint64(alarm.TimerMs(float64(min(leftMs, sleepRecheckMs)))))
}

func (e *SystemEnv) Sleep(ctx context.Context, ms uint64) error {
	until := arith.SatAddU64(e.MonoMs(), ms)
	for {
		now := e.MonoMs()
		if now >= until {
			return nil
		}
		timer := time.NewTimer(timerFor(until - now))
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		}
	}
}

func (e *SystemEnv) Go(ctx context.Context, fn func(context.Context)) Task {
	ctx, cancel := context.WithCancel(ctx)
	task := &systemTask{done: make(chan struct{}), cancel: cancel}
	e.tasks.Go(func() {
		defer close(task.done)
		defer cancel()
		fn(ctx)
	})
	return task
}

func (e *SystemEnv) NewMutex() Mutex { return make(chanMutex, 1) }

func (e *SystemEnv) Wait() { e.tasks.Wait() }

type systemTask struct {
	done   chan struct{}
	cancel context.CancelFunc
}

func (t *systemTask) Cancel() { t.cancel() }

func (t *systemTask) Wait(ctx context.Context, ms option.Opt[uint64]) bool {
	var limit <-chan time.Time
	if value, bounded := ms.Get(); bounded {
		timer := time.NewTimer(duration(value))
		defer timer.Stop()
		limit = timer.C
	}
	select {
	case <-t.done:
		return true
	case <-limit:
	case <-ctx.Done():
	}
	select {
	case <-t.done:
		return true
	default:
		return false
	}
}

func duration(ms uint64) time.Duration {
	const most = uint64(1<<63-1) / uint64(time.Millisecond)
	return time.Duration(min(ms, most)) * time.Millisecond
}

type chanMutex chan struct{}

func (m chanMutex) Lock(ctx context.Context) error {
	select {
	case m <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (m chanMutex) Unlock() { <-m }

type Counter struct{ last atomic.Uint64 }

func (c *Counter) NextRequest() uint64 { return c.last.Add(1) }
