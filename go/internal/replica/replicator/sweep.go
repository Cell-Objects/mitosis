package replicator

import (
	"context"
	"errors"
	"fmt"
	"path"

	"github.com/Cell-Objects/mitosis-go/go/internal/facets/place"
	"github.com/Cell-Objects/mitosis-go/go/internal/replica/layout"
	"github.com/Cell-Objects/mitosis-go/go/internal/replica/store"
)

var errNothingSaved = errors.New("it has saved nothing yet")

func (r *Replicator) SavedForGood(ctx context.Context, stream string, epoch uint64) (err error) {
	ctx, span := callSpan(ctx, "saved_for_good", stream, epoch, func() any { return nil })
	defer func() { endCall(span, func() any { return nil }, err) }()
	key := cellKey{stream, epoch}
	c := r.resident(key)
	if c == nil || !r.serves(c) {
		return fmt.Errorf("%s: %w", key, ErrProofLost)
	}
	if err := r.note(ctx, c); err != nil {
		return err
	}
	if err := r.syncWait(ctx, key, milliseconds(r.config.DurabilityTimeoutMs)); err != nil {
		return fmt.Errorf("bring %s into its folder: %w", key, err)
	}
	if !c.hasBegun() {
		return fmt.Errorf("%s: %w", key, errNothingSaved)
	}
	return r.StillOurs(ctx, stream, epoch)
}

const facetsListed = 100_000

func (r *Replicator) FacetsBelow(ctx context.Context, parent string, epoch uint64) (numbers []place.Number, err error) {
	ctx, span := callSpan(ctx, "facets_below", parent, epoch, func() any { return nil })
	defer func() { endCall(span, func() any { return len(numbers) }, err) }()
	ctx, cancel := r.bind(ctx)
	defer cancel()
	lost, all := "", true
	opts := store.ListOptions{Prefix: layout.RootPrefix(r.config.Prefix + "cells/" + place.Folder(parent)), Delimiter: "/"}
	for {
		page, err := r.store.List(ctx, opts)
		if err != nil {
			return nil, err
		}
		for _, folder := range page.Prefixes {
			if number, err := place.ParseNumber(path.Base(folder)); err == nil && number.Epoch <= epoch {
				numbers = append(numbers, number)
			}
		}
		for _, object := range page.Objects {
			if place.IsLost(path.Base(object.Key)) {
				lost = object.Key
			}
		}
		if page.NextToken == "" {
			break
		}
		if len(numbers) >= facetsListed {
			all = false
			r.log.Warn("more facets have files below a parent than one sweep looks at",
				"event", "facets_list_cut", "parent", parent, "epoch", epoch, "facets", len(numbers))
			break
		}
		opts.Token = page.NextToken
	}
	if !all || place.IsFacet(parent) {
		if lost, err = r.lostBelow(ctx, place.Room(parent)); err != nil {
			return nil, err
		}
	}
	if lost != "" {
		r.log.Warn("the facets of a room are not swept: a bundle with saves of it was lost, and a facet that no list names may be all that is left",
			"event", "facets_not_swept", "parent", parent, "epoch", epoch, "facets", len(numbers), "remove_after_a_look", lost)
		return nil, nil
	}
	return numbers, nil
}

func (r *Replicator) lostBelow(ctx context.Context, room string) (string, error) {
	opts := store.ListOptions{Prefix: layout.EncodeKey(r.config.Prefix + place.Lost(room)), Limit: 1}
	for {
		page, err := r.store.List(ctx, opts)
		if err != nil {
			return "", err
		}
		if len(page.Objects) > 0 {
			return page.Objects[0].Key, nil
		}
		if page.NextToken == "" {
			return "", nil
		}
		opts.Token = page.NextToken
	}
}
