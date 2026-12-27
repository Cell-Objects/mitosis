package replicator

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/superfly/ltx"

	"github.com/Cell-Objects/mitosis-go/go/internal/history/contents"
	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
)

const syncRetryPause = 50 * time.Millisecond

func (r *Replicator) syncCell(ctx context.Context, c *cell) error {
	if every(&c.comparedMs, r.clock.MonoMs(), hourMs) {
		r.compare(ctx, c)
	}
	staged, err := r.stage(ctx, c, &c.uploadedTXID, nil)
	if errors.Is(err, errClosed) {
		return err
	}
	if err == nil {
		err = staged.failed
	}
	if err != nil {
		c.lastSyncMs.Store(max(r.clock.MonoMs(), 1))
		c.ready.notify()
		return err
	}
	if err := r.uploadRows(ctx, c, staged.rows); err != nil {
		c.lastSyncMs.Store(max(r.clock.MonoMs(), 1))
		c.ready.notify()
		return err
	}
	if err := ctx.Err(); err != nil {
		return context.Cause(ctx)
	}
	if n := len(staged.rows); n > 0 {
		last := staged.rows[n-1].TXID
		raise(&c.uploadedTXID, last)
		c.creditPercell(last)
	}
	had := c.folderSeq.Load()
	raise(&c.folderSeq, staged.sample.tickets)
	if !r.creditBucket(c, staged.sample, staged.position) {
		return context.Cause(r.ctx)
	}
	if had < c.awaitedSeq.Load() {
		r.dirty.notify()
	}
	c.lastSyncMs.Store(max(r.clock.MonoMs(), 1))
	r.queueIfDue(c)
	r.pruneLocal(ctx, c)
	if every(&c.headMs, r.clock.MonoMs(), minuteMs) {
		r.putHead(ctx, c)
	}
	return nil
}

func (r *Replicator) uploadRows(ctx context.Context, c *cell, rows []Row) error {
	_, err := r.putRows(ctx, c, rows)
	return err
}

func (r *Replicator) putRows(ctx context.Context, c *cell, rows []Row) ([]contents.Package, error) {
	if len(rows) > 0 {
		if err := r.lineFirst(ctx, c); err != nil {
			return nil, err
		}
	}
	if merged, ok := MergeL0Rows(rows, r.log); ok {
		p, err := r.uploadL0(ctx, c, rows[0].TXID, rows[len(rows)-1].TXID, merged)
		return []contents.Package{p}, err
	}
	var packages []contents.Package
	for _, row := range rows {
		p, err := r.uploadL0(ctx, c, row.TXID, row.TXID, row.Body)
		if err != nil {
			return nil, err
		}
		packages = append(packages, p)
	}
	return packages, nil
}

func (r *Replicator) uploadL0(ctx context.Context, c *cell, minTXID, maxTXID uint64, body []byte) (contents.Package, error) {
	if r.isHalted() {
		return contents.Package{}, context.Cause(r.ctx)
	}
	if _, err := c.client.WriteLTXFile(ctx, 0, ltx.TXID(minTXID), ltx.TXID(maxTXID), body); err != nil {
		return contents.Package{}, fmt.Errorf("upload %s l0 %d-%d: %w", c.key, minTXID, maxTXID, err)
	}
	p := contents.Package{Folder: c.key.epoch, From: minTXID, To: maxTXID, Bytes: int64(len(body))}
	c.remembered.put(p)
	return p, nil
}

func (r *Replicator) syncWait(ctx context.Context, key cellKey, timeout time.Duration) error {
	c := r.resident(key)
	if c == nil {
		return fmt.Errorf("%s: %w", key, errNotResident)
	}
	ctx, cancel := r.bind(ctx)
	defer cancel()
	ctx, cancelTimeout := context.WithTimeout(ctx, timeout)
	defer cancelTimeout()
	return r.tracedSync(ctx, c)
}

func (r *Replicator) syncLoop() {
	for r.idle(r.dirty) {
		sinks := r.registered()
		paced := r.config.Flush > 0 && sinks != nil && sinks.shipper.Active()
		if paced && sinks.bundler.BundleActive() {
			continue
		}
		now := r.clock.MonoMs()
		for _, c := range r.active((*cell).unsynced) {
			if last := c.lastSyncMs.Load(); paced && last != 0 && now-min(now, last) < uint64(r.config.Flush.Milliseconds()) {
				continue
			}
			if r.lineComes(c) || !c.syncing.CompareAndSwap(false, true) {
				continue
			}
			if !r.tasks.spawn(func() { r.syncWorker(c, paced) }) {
				return
			}
		}
	}
}

func (r *Replicator) syncWorker(c *cell, paced bool) {
	for !r.tasks.isStopped() {
		err := c.uploads.acquire(r.ctx)
		if err == nil {
			err = r.tracedSync(r.ctx, c)
			c.uploads.release()
		}
		if errors.Is(err, errClosed) {
			break
		}
		if err != nil {
			r.log.Warn("ltx sync failed", "cell", c.key.cell, "epoch", c.key.epoch, logline.Error(err))
		}
		if !c.unsynced() || paced || err != nil && !r.pause(syncRetryPause) {
			break
		}
	}
	c.syncing.Store(false)
	if !r.tasks.isStopped() && c.unsynced() {
		r.dirty.notify()
	}
}

func (r *Replicator) idle(work signal) bool {
	timer := time.NewTimer(r.config.Idle)
	defer timer.Stop()
	select {
	case <-r.tasks.stop:
	case <-work:
	case <-timer.C:
	}
	return !r.tasks.isStopped()
}

func (r *Replicator) pause(d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-r.tasks.stop:
	case <-timer.C:
	}
	return !r.tasks.isStopped()
}
