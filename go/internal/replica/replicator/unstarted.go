package replicator

import (
	"context"
	"fmt"
	"slices"

	"github.com/Cell-Objects/mitosis-go/go/internal/facets/place"
)

func (r *Replicator) ReleaseUnstarted(ctx context.Context, cell string, epoch uint64) error {
	return closed(r.BringUnstarted(ctx, cell, epoch))
}

func (r *Replicator) BringUnstarted(ctx context.Context, cell string, epoch uint64) (*Brought, error) {
	key := cellKey{cell, epoch}
	c := r.resident(key)
	if !r.confirmedNothing(key) {
		decided(ctx, "release_unstarted", cell, epoch, "proves", func() any { return map[string]bool{"resident": c != nil} })
		return r.BringToRelease(ctx, cell, epoch)
	}
	ctx, span := callSpan(ctx, "release_unstarted", cell, epoch, func() any { return nil })
	brought := &Brought{r: r, key: key, cell: c, unstarted: true, resume: func() {}, span: span}
	if r.isHalted() {
		err := fmt.Errorf("%s: %w", key, context.Cause(r.ctx))
		brought.CallOff(err)
		return nil, err
	}
	decided(ctx, "release_unstarted", cell, epoch, "nothing_confirmed", func() any { return nil })
	return brought, nil
}

func (r *Replicator) confirmedNothing(key cellKey) bool {
	return !slices.ContainsFunc(append(place.Above(key.cell), key.cell), func(name string) bool {
		c := r.resident(cellKey{name, key.epoch})
		return c == nil || !c.rebuildable || c.reqSeq.Load() != 0
	})
}
