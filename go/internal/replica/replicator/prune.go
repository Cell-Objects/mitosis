package replicator

import (
	"context"
	"os"
	"path/filepath"

	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
	"github.com/Cell-Objects/mitosis-go/go/internal/replica/layout"
	"github.com/Cell-Objects/mitosis-go/go/internal/replica/ltxfmt"
)

const unlistedNoticeMs = 60_000

func (r *Replicator) pruneLocal(ctx context.Context, c *cell) {
	if r.isHalted() {
		return
	}
	if c.compaction != nil {
		if !c.compaction.run.tryAcquire() {
			return
		}
		defer c.compaction.run.release()
	}
	if c.lock.acquire(ctx) != nil {
		return
	}
	defer c.lock.release()
	if c.hasEnded() || c.captured == 0 {
		return
	}
	floor := min(c.uploadedTXID.Load(), c.durableTXID.Load(), uint64(c.captured)-1)
	dir := layout.LevelDir(c.metaPath, 0)
	entries, found, err := outcome.Get(outcome.File(os.ReadDir(dir)))
	if err != nil {
		if now := r.clock.MonoMs(); !c.unlistedSaid || now-min(now, c.unlistedMs) >= unlistedNoticeMs {
			c.unlistedSaid, c.unlistedMs = true, now
			r.log.Warn("local l0 directory could not be listed; its uploaded files stay", "event", "local_l0_unlisted",
				"cell", c.key.cell, "epoch", c.key.epoch, "path", dir, logline.Error(err))
		}
		return
	}
	if !found {
		return
	}
	for _, entry := range entries {
		_, maxTXID, ok := ltxfmt.ParseFilename(entry.Name())
		if !ok || uint64(maxTXID) > floor {
			continue
		}
		path := filepath.Join(dir, entry.Name())
		if err := outcome.Removed(os.Remove(path)); err != nil {
			r.log.Warn("a local l0 file could not be deleted", "path", path, logline.Error(err))
			return
		}
	}
}
