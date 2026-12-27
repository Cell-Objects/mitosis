package replicator

import (
	"errors"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
	"github.com/Cell-Objects/mitosis-go/go/internal/replica/bundle"
	"github.com/Cell-Objects/mitosis-go/go/internal/testhooks"
)

type credit struct {
	cell     *cell
	sample   sample
	position uint64
}

func (r *Replicator) bundleLoop() {
	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		select {
		case <-r.tasks.stop:
		case <-timer.C:
		}
		if r.tasks.isStopped() {
			return
		}
		timer.Reset(r.config.Flush)
		if sinks := r.registered(); sinks != nil && sinks.bundler.BundleActive() {
			r.flushBundle(sinks.bundler)
		}
	}
}

func (r *Replicator) flushBundle(bundler Bundler) {
	var entries []bundle.Entry
	var credits []credit
	for _, c := range r.active((*cell).dirty) {
		if !c.mayGo(credits, (*line).inBucket) {
			continue
		}
		staged, err := r.stage(r.ctx, c, &c.durableTXID, nil)
		if errors.Is(err, errNoteFirst) {
			continue
		}
		if err != nil {
			r.log.Warn("capture for a bundle failed", "cell", c.key.cell, "epoch", c.key.epoch, logline.Error(err))
			continue
		}
		for _, row := range staged.rows {
			entries = append(entries, bundle.Entry{
				Cell: c.key.cell, CellEpoch: c.key.epoch, TXID: row.TXID, Bytes: row.Body,
			})
		}
		if staged.failed != nil {
			r.log.Warn("read for a bundle failed", "cell", c.key.cell, "epoch", c.key.epoch, logline.Error(staged.failed))
			continue
		}
		credits = append(credits, credit{c, staged.sample, staged.position})
	}
	if len(credits) == 0 || r.isHalted() {
		return
	}
	if len(entries) > 0 {
		if !bundler.PutBundle(r.ctx, entries) {
			return
		}
		r.log.Info("flushed a bundle", "event", "log_bundle_flush", "entries", len(entries), "cells", len(credits))
	}
	for _, credit := range credits {
		if !r.creditBucket(credit.cell, credit.sample, credit.position) {
			return
		}
		credit.cell.lastSyncMs.Store(max(r.clock.MonoMs(), 1))
		r.queueIfDue(credit.cell)
	}
	if len(entries) == 0 {
		return
	}
	testhooks.PauseCells("bundle.credited", func() []string {
		cells := make([]string, len(credits))
		for at, credit := range credits {
			cells[at] = credit.cell.key.cell
		}
		return cells
	}, nil)
}
