package leader

import (
	"context"
	"sync"
)

type tasks struct {
	ctx      context.Context
	cancel   context.CancelFunc
	stopping chan struct{}

	mu      sync.Mutex
	stopped bool
	running int
	idle    chan struct{}
}

func newTasks() *tasks {
	ctx, cancel := context.WithCancel(context.Background())
	return &tasks{ctx: ctx, cancel: cancel, stopping: make(chan struct{}), idle: make(chan struct{})}
}

func (t *tasks) run(work func()) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.stopped {
		return false
	}
	t.running++
	go func() {
		defer func() {
			t.mu.Lock()
			defer t.mu.Unlock()
			t.running--
			t.settle()
		}()
		work()
	}()
	return true
}

func (t *tasks) settle() {
	if t.stopped && t.running == 0 {
		close(t.idle)
	}
}

func (t *tasks) stop() {
	t.mu.Lock()
	defer t.mu.Unlock()
	if !t.stopped {
		t.stopped = true
		close(t.stopping)
		t.settle()
	}
}

func (t *tasks) kill() {
	t.stop()
	t.cancel()
}

func (t *tasks) isStopped() bool {
	select {
	case <-t.stopping:
		return true
	default:
		return false
	}
}

func (t *tasks) join(ctx context.Context) error {
	select {
	case <-t.idle:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
