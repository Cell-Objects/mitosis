package replicator

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
)

func (r *Replicator) stopCause() error { return cmp.Or(context.Cause(r.ctx), ErrStopped) }

func (r *Replicator) RequestStop() {
	r.tasks.requestStop()
	r.registration.mu.Lock()
	r.registration.current = nil
	r.registration.mu.Unlock()

	r.closeGate.Lock()
	defer r.closeGate.Unlock()
	r.closeTasks.requestStop()
	r.cellsMu.Lock()
	cells := r.cells
	r.cells = map[cellKey]*cell{}
	for _, c := range cells {
		r.recordTail(c)
		r.ledger.cutOff(c.key)
	}
	r.cellsMu.Unlock()
	for _, c := range cells {
		r.keepStopped(c, true)
	}
	r.settleOnce.Do(func() { close(r.settled) })
}

func (r *Replicator) Settle(ctx context.Context) {
	var lost <-chan struct{}
	if r.engine != nil {
		lost = r.engine.Lost()
	}
	select {
	case <-r.ctx.Done():
	case <-lost:
	default:
		return
	}
	select {
	case <-r.settled:
	case <-ctx.Done():
	}
}

func (r *Replicator) Halt(cause error) {
	r.cancel(cause)
	r.RequestStop()
}

func (r *Replicator) Close(ctx context.Context) error {
	r.RequestStop()
	joined := make(chan struct{})
	go func() {
		defer close(joined)
		r.tasks.join()
		r.closeTasks.join()
	}()
	select {
	case <-joined:
	case <-ctx.Done():
		r.cancel(ErrStopped)
		<-joined
	}
	r.cancel(ErrStopped)
	r.watch.Wait()

	r.stoppedMu.Lock()
	left := r.stopped
	r.stopped = map[cellKey]*stoppedCell{}
	r.stoppedMu.Unlock()
	var errs []error
	for _, key := range slices.SortedFunc(maps.Keys(left), compareKeys) {
		if _, err := r.closeCapture(ctx, left[key].cell); err != nil {
			errs = append(errs, fmt.Errorf("close %s: %w", key, err))
			if errors.Is(err, ErrUnanswered) {
				r.keepStopped(left[key].cell, true)
			}
		}
	}
	return errors.Join(errs...)
}
