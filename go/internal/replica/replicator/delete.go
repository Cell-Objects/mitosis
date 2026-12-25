package replicator

import (
	"context"
	"os"
	"path/filepath"
	"slices"

	"github.com/Cell-Objects/mitosis-go/go/internal/replica/layout"
	"github.com/Cell-Objects/mitosis-go/go/internal/replica/store"
)

func (r *Replicator) Discard(cell string, epoch uint64) {
	decided(context.Background(), "discard", cell, epoch, "proof_failed", func() any { return nil })
	r.remove(cellKey{cell, epoch}, false)
}

func (r *Replicator) DeleteLocal(cell string, epoch uint64) {
	key := cellKey{cell, epoch}
	r.cellsMu.Lock()
	c := r.cells[key]
	delete(r.cells, key)
	r.cellsMu.Unlock()
	if c == nil {
		decided(context.Background(), "delete_local", cell, epoch, "not_resident", func() any { return nil })
		return
	}
	decided(context.Background(), "delete_local", cell, epoch, "closing", func() any { return nil })
	if last, known := r.closeRemoved(c, false); known {
		raise(&c.durableTXID, last)
	} else {
		r.log.Warn("deleted stream has no staged position; its shipped batches stay retained", "cell", cell, "epoch", epoch)
	}
}

func (r *Replicator) DeleteStreams(ctx context.Context, stream string) (err error) {
	ctx, span := callSpan(ctx, "delete_streams", stream, 0, func() any { return nil })
	defer func() { endCall(span, func() any { return nil }, err) }()
	ctx, cancel := r.bind(ctx)
	defer cancel()
	r.ledger.forgetDeleted(stream)
	var keys []string
	opts := store.ListOptions{Prefix: layout.RootPrefix(r.config.Prefix + "cells/" + stream)}
	for {
		page, err := r.store.List(ctx, opts)
		if err != nil {
			return err
		}
		for _, object := range page.Objects {
			keys = append(keys, object.Key)
		}
		if page.NextToken == "" {
			break
		}
		opts.Token = page.NextToken
	}
	for batch := range slices.Chunk(keys, 1000) {
		if err := r.store.Delete(ctx, batch); err != nil {
			return err
		}
	}
	return os.RemoveAll(filepath.Join(r.config.Watch, filepath.FromSlash(stream)))
}
