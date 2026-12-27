package replicator

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
	"github.com/Cell-Objects/mitosis-go/go/internal/testhooks"
	"github.com/Cell-Objects/mitosis-go/go/internal/trace"
)

const finalBarrierTimeout = 10 * time.Second

type Abandon struct{ requested atomic.Bool }

func (a *Abandon) Request() { a.requested.Store(true) }

func (a *Abandon) isRequested() bool { return a != nil && a.requested.Load() }

var ErrAbandoned = errors.New("the eviction was abandoned: a request arrived before the cell was closed")

type Brought struct {
	r         *Replicator
	key       cellKey
	cell      *cell
	preserve  bool
	resume    func()
	unstarted bool
	saved     bool
	leftMore  bool
	span      *trace.Span
}

func (b *Brought) Saved() bool { return b.saved }

func (c *cell) hasBegun() bool { return !c.remembered.unchanged() && c.percellCoverage() > 0 }

func (b *Brought) Close() {
	if b.unstarted {
		b.r.log.Info("closed a cell that did not start; it confirmed nothing, so nothing is uploaded",
			"event", "unstarted_cell_closed", "cell", b.key.cell, "epoch", b.key.epoch)
	}
	b.r.remove(b.key, b.preserve)
	if !b.GivenUp() && b.cell.allInFolder() {
		b.r.ledger.endInOrder(b.key)
	} else {
		b.leftMore = true
		b.r.ledger.cutOff(b.key)
	}
	b.over(nil)
}

func (b *Brought) LeftMore() bool { return b.leftMore }

func (c *cell) allInFolder() bool {
	last := c.ended.Load()
	return last != nil && uint64(*last) <= c.percellCoverage()
}

func (b *Brought) CallOff(why error) { b.over(why) }

func (b *Brought) over(err error) {
	b.resume()
	endCall(b.span, func() any { return nil }, err)
}

func closed(b *Brought, err error) error {
	if err == nil {
		b.Close()
	}
	return err
}

func (r *Replicator) Evict(ctx context.Context, cell string, epoch uint64, preserveLocal bool, abandon *Abandon) error {
	return closed(r.BringToEvict(ctx, cell, epoch, preserveLocal, abandon))
}

func (r *Replicator) BringToEvict(ctx context.Context, cell string, epoch uint64, preserveLocal bool, abandon *Abandon) (_ *Brought, err error) {
	ctx, span := callSpan(ctx, "evict", cell, epoch, func() any { return map[string]any{"preserve_local": preserveLocal} })
	key := cellKey{cell, epoch}
	c := r.resident(key)
	brought := &Brought{r: r, key: key, cell: c, preserve: preserveLocal, resume: func() {}, span: span}
	defer func() {
		if err != nil {
			brought.CallOff(err)
		}
	}()
	if c == nil {
		return nil, fmt.Errorf("%s: %w", key, errNotResident)
	}
	ctx, cancel := r.bind(ctx)
	defer cancel()
	startedMs := r.clock.MonoMs()
	if abandon.isRequested() {
		return nil, fmt.Errorf("%s: %w", key, ErrAbandoned)
	}

	if c.compaction != nil {
		brought.resume = c.compaction.pause()
	}
	testhooks.Pause("evict.publishing", cell, nil)
	r.compare(ctx, c)
	if err := r.syncWait(ctx, key, milliseconds(r.config.DurabilityTimeoutMs)); err != nil {
		return nil, fmt.Errorf("final durability failed for %s: %w", key, err)
	}
	if !r.EpochReplicated(ctx, cell, epoch) {
		return nil, errNothingReplicated(key)
	}
	if err := ctx.Err(); err != nil {
		return nil, context.Cause(ctx)
	}
	if abandon.isRequested() {
		return nil, fmt.Errorf("%s: %w", key, ErrAbandoned)
	}
	r.log.Info("final durability barrier passed", "event", "eviction_durability_barrier",
		"cell", cell, "epoch", epoch, "elapsed_ms", r.clock.MonoMs()-startedMs)
	brought.saved = c.hasBegun()
	r.putHead(ctx, c)
	return brought, nil
}

func (r *Replicator) Release(ctx context.Context, cell string, epoch uint64) error {
	return closed(r.BringToRelease(ctx, cell, epoch))
}

func (r *Replicator) BringToRelease(ctx context.Context, cell string, epoch uint64) (*Brought, error) {
	ctx, span := callSpan(ctx, "release", cell, epoch, func() any { return nil })
	key := cellKey{cell, epoch}
	c := r.resident(key)
	brought := &Brought{r: r, key: key, cell: c, preserve: true, resume: func() {}, span: span}
	if c != nil {
		r.compare(ctx, c)
	}
	if err := r.finalBarrier(ctx, cell, epoch); err != nil {
		brought.CallOff(err)
		return nil, err
	}
	brought.saved = c != nil && c.hasBegun()
	if c := r.resident(key); c != nil {
		r.putHead(ctx, c)
	}
	return brought, nil
}

func (r *Replicator) compare(ctx context.Context, c *cell) {
	if c.vfs != "" {
		return
	}
	started := r.clock.MonoMs()
	compared, err := r.engine.Compare(ctx, c.key.cell, c.key.epoch)
	switch {
	case err != nil:
		r.log.Warn("a cell was not compared with its copy", "event", "copy_not_compared", "cell", c.key.cell, "epoch", c.key.epoch, logline.Error(err))
	case compared.Pages > 0:
		r.log.Error("the copy of a cell differed from its database; the pages that differed are copied now",
			"event", "copy_differed", "cell", c.key.cell, "epoch", c.key.epoch, "pages", compared.Pages)
	case !compared.Skipped:
		r.log.Info("a cell is the same as its copy", "event", "copy_compared", "cell", c.key.cell, "epoch", c.key.epoch, "ms", r.clock.MonoMs()-started)
	}
}

func (r *Replicator) finalBarrier(ctx context.Context, cell string, epoch uint64) error {
	key := cellKey{cell, epoch}
	startedMs := r.clock.MonoMs()
	if err := r.syncWait(ctx, key, finalBarrierTimeout); err != nil {
		return fmt.Errorf("final durability failed for %s: %w", key, err)
	}
	r.log.Info("final durability barrier passed", "event", "final_durability_barrier",
		"cell", cell, "epoch", epoch, "elapsed_ms", r.clock.MonoMs()-startedMs)
	return nil
}

func (r *Replicator) CloseForReload(ctx context.Context, cell string, epoch uint64) (err error) {
	ctx, span := callSpan(ctx, "close_for_reload", cell, epoch, func() any { return nil })
	defer func() { endCall(span, func() any { return nil }, err) }()
	if err := r.finalBarrier(ctx, cell, epoch); err != nil {
		return err
	}
	key := cellKey{cell, epoch}
	if c := r.resident(key); c != nil {
		if err := r.pin(ctx, c); err != nil {
			return err
		}
	}
	defer r.turn(key)()
	c := r.take(key)
	if c != nil && c.vfs != "" {
		r.closeRemoved(c, false)
		return nil
	}
	if c != nil {
		if _, err := r.closeCapture(r.ctx, c); err != nil {
			if errors.Is(err, ErrUnanswered) {
				r.keepStopped(c, true)
			}
			return fmt.Errorf("close managed replica for %s: %w", key, err)
		}
	}
	path := r.dbPath(key)
	present, err := fileAt(path)
	if err != nil {
		return err
	}
	if !present {
		return fmt.Errorf("resident database is missing: %s", path)
	}
	return nil
}

func (r *Replicator) CloseInPlace(ctx context.Context, cell string, epoch uint64) (err error) {
	ctx, span := callSpan(ctx, "close_in_place", cell, epoch, func() any { return nil })
	defer func() { endCall(span, func() any { return nil }, err) }()
	key := cellKey{cell, epoch}
	done := make(chan error, 1)
	if err := r.startClose(key, done); err != nil {
		return err
	}
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		return context.Cause(ctx)
	}
}

func (r *Replicator) startClose(key cellKey, done chan<- error) error {
	r.closeGate.Lock()
	defer r.closeGate.Unlock()
	c := r.take(key)
	if c == nil {
		r.stoppedMu.Lock()
		stopped := r.stopped[key]
		retry := stopped != nil && stopped.retry
		r.stoppedMu.Unlock()
		if stopped == nil {
			done <- nil
			return nil
		}
		if !retry {
			return fmt.Errorf("the close of %s is incomplete; wait for it or finish the shutdown", key)
		}
		c = stopped.cell
	}
	r.keepStopped(c, false)
	if !r.closeTasks.spawn(func() { done <- r.finishClose(c) }) {
		r.keepStopped(c, true)
		return fmt.Errorf("the close of %s was left to the shutdown", key)
	}
	return nil
}

func (r *Replicator) finishClose(c *cell) error {
	_, err := r.closeCapture(r.ctx, c)
	if errors.Is(err, ErrUnanswered) {
		r.log.Warn("a cell's close got no answer", "cell", c.key.cell, "epoch", c.key.epoch, logline.Error(err))
		r.keepStopped(c, true)
		return err
	}
	if err != nil {
		r.log.Warn("close managed replica failed during removal", "cell", c.key.cell, "epoch", c.key.epoch, logline.Error(err))
	}
	r.stoppedMu.Lock()
	defer r.stoppedMu.Unlock()
	if at := r.stopped[c.key]; at != nil && at.cell == c {
		delete(r.stopped, c.key)
	}
	return nil
}

func (r *Replicator) keepStopped(c *cell, retry bool) {
	r.stoppedMu.Lock()
	defer r.stoppedMu.Unlock()
	r.stopped[c.key] = &stoppedCell{c, retry}
}

func (r *Replicator) remove(key cellKey, preserve bool) {
	defer r.turn(key)()
	if c := r.take(key); c != nil {
		r.closeRemoved(c, preserve)
	}
}

func (r *Replicator) closeRemoved(c *cell, preserve bool) {
	r.ledger.noteCovered(c.key, c.percellCoverage())
	closed, err := r.closeCapture(r.ctx, c)
	if errors.Is(err, ErrUnanswered) {
		if c.deleted.Load() && errors.Is(err, ErrStillOpen) {
			r.log.Error("the engine still runs a facet that it had deleted: a fault of the engine; what this run saves from now on is lost",
				"event", "deleted_facet_still_open", "facet", c.key.cell, "epoch", c.key.epoch, logline.Error(err))
		} else {
			r.log.Warn("a cell's close got no answer; its files stay", "cell", c.key.cell, "epoch", c.key.epoch, logline.Error(err))
		}
		r.keepStopped(c, true)
		return
	}
	if err != nil {
		r.log.Warn("close managed replica failed; discarding local snapshot", "cell", c.key.cell, "epoch", c.key.epoch, logline.Error(err))
		preserve = false
	}
	r.clearLocal(c, preserve && c.vfs == "" && closed.Known && closed.Sum != 0, closed)
}

func (r *Replicator) closeCapture(ctx context.Context, c *cell) (Closed, error) {
	if c.compaction != nil {
		c.compaction.cancel()
	}
	if err := c.lock.acquire(ctx); err != nil {
		return Closed{}, fmt.Errorf("%w: %w", ErrUnanswered, err)
	}
	defer c.lock.release()
	if c.closed {
		return Closed{}, nil
	}
	closed, err := r.engine.Close(ctx, c.key.cell, c.key.epoch)
	if !errors.Is(err, ErrUnanswered) {
		c.closed = true
	}
	last := c.captured
	c.ended.Store(&last)
	return closed, err
}
