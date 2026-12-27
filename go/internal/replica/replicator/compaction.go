package replicator

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
	"github.com/Cell-Objects/mitosis-go/go/internal/replica/bundle"
	"github.com/Cell-Objects/mitosis-go/go/internal/replica/client"
)

type compaction struct {
	cell    *cell
	fetcher *sinkFetcher

	compactedTXID atomic.Uint64
	retryAfterMs  atomic.Uint64
	failures      atomic.Uint64
	queued        atomic.Bool
	run           semaphore

	mu        sync.Mutex
	cancelled bool
	paused    int
	stopRound context.CancelFunc
}

func (c *compaction) halted() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.cancelled || c.paused > 0
}

func (c *compaction) isCancelled() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.cancelled
}

func (c *compaction) begin(parent context.Context) (ctx context.Context, end func(), ok bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.cancelled || c.paused > 0 {
		return nil, nil, false
	}
	ctx, cancel := context.WithCancel(parent)
	c.stopRound = cancel
	return ctx, func() {
		cancel()
		c.mu.Lock()
		c.stopRound = nil
		c.mu.Unlock()
	}, true
}

func (c *compaction) cancel() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.cancelled = true
	if c.stopRound != nil {
		c.stopRound()
	}
}

func (c *compaction) pause() (end func()) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.paused++
	if c.stopRound != nil {
		c.stopRound()
	}
	return func() {
		c.mu.Lock()
		c.paused--
		c.mu.Unlock()
	}
}

func (r *Replicator) queueIfDue(c *cell) {
	switch {
	case c.compaction == nil:
	case r.unfolded(c) >= r.config.Compaction.MinTXIDs:
		r.queueCompaction(c, "fold")
	case c.remembered.due(r.config.Limits):
		r.queueCompaction(c, "tidy")
	}
}

func (r *Replicator) unfolded(c *cell) uint64 {
	durable, folder := c.durableTXID.Load(), c.percellCoverage()
	return durable - min(durable, folder)
}

type compactionWork struct {
	cell     *cell
	trigger  string
	queuedMs uint64
}

type workQueue struct {
	mu    sync.Mutex
	items []compactionWork
	added signal
}

func (q *workQueue) push(work compactionWork) {
	q.mu.Lock()
	q.items = append(q.items, work)
	q.mu.Unlock()
	q.added.notify()
}

func (q *workQueue) pop() (work compactionWork, ok bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if len(q.items) == 0 {
		return work, false
	}
	work = q.items[0]
	q.items[0] = compactionWork{}
	q.items = q.items[1:]
	return work, true
}

func (r *Replicator) queueCompaction(c *cell, trigger string) {
	p := c.compaction
	if p == nil || p.halted() || r.clock.MonoMs() < p.retryAfterMs.Load() || !p.queued.CompareAndSwap(false, true) {
		return
	}
	r.compactionsOf(c.key.cell).push(compactionWork{c, trigger, r.clock.MonoMs()})
}

func (r *Replicator) compactionLoop(queue *workQueue) {
	slots := newSemaphore(r.config.Compaction.Workers)
	for {
		work, ok := queue.pop()
		if !ok {
			select {
			case <-r.tasks.stop:
				return
			case <-queue.added:
			}
			continue
		}
		select {
		case <-r.tasks.stop:
			return
		case slots <- struct{}{}:
		}
		started := r.tasks.spawn(func() {
			outcome, again := r.tracedCompact(work)
			slots.release()
			if again > 0 && outcome != compactionCancelled && r.pause(again) {
				r.queueIfDue(work.cell)
			}
		})
		if !started {
			return
		}
	}
}

type compactionOutcome string

const (
	compactionAdvanced  compactionOutcome = "ok"
	compactionCurrent   compactionOutcome = "no_work"
	compactionFailed    compactionOutcome = "error"
	compactionCancelled compactionOutcome = "cancelled"
	compactionWaits     compactionOutcome = "waits_for_its_line"
)

const lineWait = 2 * time.Second

func (r *Replicator) compactCell(work compactionWork) (outcome compactionOutcome, again time.Duration) {
	c, p := work.cell, work.cell.compaction
	ctx, end, ok := p.begin(r.ctx)
	if !ok {
		p.queued.Store(false)
		return compactionCancelled, 0
	}
	defer end()
	if err := p.run.acquire(ctx); err != nil {
		p.queued.Store(false)
		return compactionCancelled, 0
	}
	defer p.run.release()

	position := func() [2]uint64 { return [2]uint64{c.durableTXID.Load(), c.percellTXID.Load()} }
	before := position()
	startedMs := r.clock.MonoMs()
	var done tidied
	there, err := r.lineNow(ctx, c)
	if there {
		done, err = r.tidy(ctx, c)
	}
	elapsed := milliseconds(r.clock.MonoMs() - startedMs)

	switch {
	case ctx.Err() != nil:
		outcome = compactionCancelled
	case err != nil:
		outcome = compactionFailed
	case !there:
		outcome = compactionWaits
	case done.worked():
		outcome = compactionAdvanced
	default:
		outcome = compactionCurrent
	}
	logged := []any{"event", "room_tidied", "trigger", work.trigger, "cell", c.key.cell, "epoch", c.key.epoch,
		"result", string(outcome), "up_to", done.upTo, "packages", done.packages, "folded", done.folded,
		"merged", done.merged, "merged_bytes", done.mergedBytes, "deleted", done.deleted,
		"queue_ms", startedMs - work.queuedMs, "elapsed_ms", elapsed.Milliseconds()}
	switch {
	case outcome == compactionWaits:
	case outcome == compactionFailed:
		r.log.Warn("tidied a room", append(logged, logline.Error(err))...)
	default:
		r.log.Info("tidied a room", logged...)
	}

	switch {
	case outcome == compactionWaits:
		again = lineWait
		p.retryAfterMs.Store(r.clock.MonoMs() + uint64(again.Milliseconds()))
	case outcome == compactionFailed:
		again = min(30*time.Second<<min(p.failures.Add(1)-1, 4), 300*time.Second)
		p.retryAfterMs.Store(r.clock.MonoMs() + uint64(again.Milliseconds()))
	default:
		p.failures.Store(0)
		p.retryAfterMs.Store(0)
	}
	p.queued.Store(false)

	switch outcome {
	case compactionAdvanced:
		again = max(min(elapsed, 2*time.Second), time.Nanosecond)
	case compactionCurrent:
		if position() != before {
			again = max(min(elapsed, 2*time.Second), time.Nanosecond)
		}
	case compactionCancelled:
		return outcome, 0
	case compactionFailed, compactionWaits:
	}
	if p.isCancelled() {
		return outcome, 0
	}
	return outcome, again
}

type sinkFetcher struct {
	r   *Replicator
	key cellKey

	mu     sync.Mutex
	rows   []client.LocatedRow
	loaded bool
}

func (f *sinkFetcher) reset() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.rows, f.loaded = nil, false
}

func (f *sinkFetcher) Rows(ctx context.Context) ([]client.LocatedRow, error) {
	f.mu.Lock()
	rows, loaded := f.rows, f.loaded
	f.mu.Unlock()
	if loaded {
		return rows, nil
	}
	if sinks := f.r.registered(); sinks != nil {
		var err error
		if rows, err = sinks.bundler.RowsFor(ctx, f.key.cell, f.key.epoch); err != nil {
			return nil, err
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.rows, f.loaded = rows, true
	return rows, nil
}

var errNoBundler = errors.New("no bundle sink")

func (f *sinkFetcher) Fetch(ctx context.Context, located client.LocatedRow) ([]byte, error) {
	sinks := f.r.registered()
	if sinks == nil {
		return nil, errNoBundler
	}
	body, err := sinks.bundler.FetchBundle(ctx, located.Source)
	if err != nil {
		return nil, err
	}
	return bundle.Slice(body, located.Row)
}
