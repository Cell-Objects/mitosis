package replicator

import (
	"context"
	"fmt"
)

func (r *Replicator) ReleaseUnstarted(ctx context.Context, cell string, epoch uint64) (err error) {
	key := cellKey{cell, epoch}
	c := r.resident(key)
	if c == nil || !c.rebuildable || c.reqSeq.Load() != 0 {
		decided(ctx, "release_unstarted", cell, epoch, "proves", func() any { return map[string]bool{"resident": c != nil} })
		return r.Release(ctx, cell, epoch)
	}
	ctx, span := callSpan(ctx, "release_unstarted", cell, epoch, func() any { return nil })
	defer func() { endCall(span, func() any { return nil }, err) }()
	if r.isHalted() {
		return fmt.Errorf("%s: %w", key, context.Cause(r.ctx))
	}
	decided(ctx, "release_unstarted", cell, epoch, "nothing_confirmed", func() any { return nil })
	r.log.Info("closed a cell that did not start; it confirmed nothing, so nothing is uploaded",
		"event", "unstarted_cell_closed", "cell", cell, "epoch", epoch)
	r.remove(key, false)
	return nil
}
