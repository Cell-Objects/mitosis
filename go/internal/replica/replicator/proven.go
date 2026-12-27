package replicator

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/facets/place"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/durability"
)

var (
	ErrProofLost = errors.New("nothing here can be proven any more at this epoch")
	ErrNotOurs   = errors.New("the room has another owner")
)

func (r *Replicator) Proven(ctx context.Context, facet string, epoch uint64) (err error) {
	ctx, span := callSpan(ctx, "proven", facet, epoch, func() any { return nil })
	defer func() { endCall(span, func() any { return nil }, err) }()

	names := append([]string{facet}, place.Above(facet)...)
	slices.Reverse(names)
	chain := make([]*cell, len(names))
	for at, name := range names {
		key := cellKey{name, epoch}
		if chain[at] = r.resident(key); chain[at] == nil || !r.serves(chain[at]) {
			return fmt.Errorf("%s: %w", key, ErrProofLost)
		}
	}
	for _, c := range chain[:len(chain)-1] {
		if err := r.note(ctx, c); err != nil {
			return err
		}
	}
	waits := make([]durability.ProofWait, len(chain))
	for at, c := range chain {
		waits[at] = r.takeTicket(ctx, c)
	}
	r.dirty.notify()
	r.dirtyShip.notify()
	ended := func() bool {
		return slices.ContainsFunc(chain, func(c *cell) bool { return !r.serves(c) })
	}
	fromBucket := false
	for at, c := range chain {
		source, err := r.awaitProof(ctx, c, waits[at], chain)
		if err != nil {
			if errors.Is(err, errUnreadable) || ended() {
				return fmt.Errorf("%w: %w", ErrProofLost, err)
			}
			return err
		}
		fromBucket = fromBucket || source == core.ProofSourceBucket
	}
	if fromBucket {
		if err := r.StillOurs(ctx, facet, epoch); err != nil {
			return err
		}
	}
	if ended() {
		return fmt.Errorf("%s ended while it was proven: %w", facet, ErrProofLost)
	}
	return nil
}

func (r *Replicator) note(ctx context.Context, c *cell) error {
	if !c.remembered.unchanged() {
		return nil
	}
	ctx, cancel := r.bind(ctx)
	defer cancel()
	if err := r.begin(ctx, c); err != nil {
		return fmt.Errorf("the note of %s: %w", c.key, err)
	}
	return nil
}

func (r *Replicator) StillOurs(ctx context.Context, stream string, epoch uint64) error {
	room := place.Room(stream)
	ours, err := r.looksWhoOwns(ctx, room, epoch)
	if err != nil {
		return fmt.Errorf("who owns %s: %w", room, err)
	}
	if !ours {
		return fmt.Errorf("%s at epoch %d: %w", room, epoch, ErrNotOurs)
	}
	return nil
}

func (r *Replicator) Serves(stream string, epoch uint64) bool {
	c := r.resident(cellKey{stream, epoch})
	return c != nil && !c.runOver.Load()
}

func (r *Replicator) serves(c *cell) bool { return r.resident(c.key) == c && !c.runOver.Load() }
