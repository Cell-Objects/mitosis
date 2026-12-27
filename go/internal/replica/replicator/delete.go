package replicator

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"

	"github.com/Cell-Objects/mitosis-go/go/internal/facets/place"
	"github.com/Cell-Objects/mitosis-go/go/internal/replica/layout"
	"github.com/Cell-Objects/mitosis-go/go/internal/replica/store"
	"github.com/Cell-Objects/mitosis-go/go/internal/testhooks"
)

func (r *Replicator) Discard(cell string, epoch uint64) {
	decided(context.Background(), "discard", cell, epoch, "proof_failed", func() any { return nil })
	r.remove(cellKey{cell, epoch}, false)
}

func (r *Replicator) DeleteLocal(cell string, epoch uint64) {
	decided(context.Background(), "delete_local", cell, epoch, "closing", func() any { return nil })
	key := cellKey{cell, epoch}
	defer r.turn(key)()
	c := r.take(key)
	if c == nil {
		return
	}
	c.deleted.Store(true)
	c.ready.notify()
	for _, above := range place.Above(cell) {
		if c := r.resident(cellKey{above, epoch}); c != nil {
			c.ready.notify()
		}
	}
	r.closeRemoved(c, false)
}

var errDeleted = errors.New("the facet was deleted")

func (r *Replicator) DeleteStreams(ctx context.Context, stream string) (err error) {
	ctx, span := callSpan(ctx, "delete_streams", stream, 0, func() any { return nil })
	defer func() { endCall(span, func() any { return nil }, err) }()
	if err := place.Check(stream); err != nil {
		return err
	}
	ctx, cancel := r.bind(ctx)
	defer cancel()
	if !r.ledger.IsGone(stream) {
		return fmt.Errorf("%s is not gone, so none of its files is deleted", stream)
	}
	if err := os.RemoveAll(filepath.Join(r.config.Watch, filepath.FromSlash(stream))); err != nil {
		return err
	}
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
	if len(keys) > 0 {
		testhooks.Pause("facet.cleaning", place.Room(stream), nil)
	}
	for batch := range slices.Chunk(keys, 1000) {
		if err := r.store.Delete(ctx, batch); err != nil {
			return err
		}
	}
	return nil
}
