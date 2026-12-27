package streams

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/Cell-Objects/mitosis-go/go/internal/facets/place"
	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
	"github.com/Cell-Objects/mitosis-go/go/internal/replica/replicator"
)

const broughtAtOnce = 16

const (
	stopRetryFirst = 50 * time.Millisecond
	stopRetryMax   = 5 * time.Second
)

func (s *Streams) Stopping(cell string, epoch uint64) []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	r := s.at(cell, epoch)
	if r == nil {
		return nil
	}
	r.stop()
	return r.open()
}

func (s *Streams) awaitOpenings(ctx context.Context, cell string, epoch uint64) error {
	s.mu.Lock()
	var openings map[string]*run
	if r := s.at(cell, epoch); r != nil {
		openings = r.stop()
	}
	s.mu.Unlock()
	return await(ctx, openings)
}

type Brought interface {
	Close()
	CallOff(why error)
	Saved() bool
}

var ErrGone = errors.New("the stream has gone and left nothing")

func (s *Streams) LeaveRoot(ctx context.Context, cell string, epoch uint64, rootResident bool,
	bring func(ctx context.Context, stream string) (Brought, error)) error {
	var brought []Brought
	callOff := func(why error) error {
		for _, b := range brought {
			b.CallOff(why)
		}
		if rootResident {
			s.Resume(cell, epoch)
		}
		return why
	}
	if err := s.awaitOpenings(ctx, cell, epoch); err != nil {
		return callOff(err)
	}
	open, leaving := s.toLeave(cell, epoch)
	if rootResident {
		open = slices.Insert(open, 0, cell)
	}
	complete := places{}
	together := func(streams []string) error {
		there, err := bringTogether(ctx, streams, bring)
		for i, b := range there {
			if b != nil {
				brought, complete[streams[i]] = append(brought, b), b.Saved()
			}
		}
		return err
	}
	deleted := places{}
	var below []string
	for _, level := range levels(open) {
		var living []string
		for _, stream := range level {
			above := place.Above(stream)
			switch {
			case deleted.cover(stream):
				below = append(below, stream)
			case len(above) > 0 && leaving[stream] && complete[above[0]]:
				deleted[stream], below = true, append(below, stream)
			default:
				living = append(living, stream)
			}
		}
		if err := together(living); err != nil {
			return callOff(err)
		}
	}
	if len(deleted) > 0 {
		if err := s.gone(ctx, cell, epoch, slices.Sorted(maps.Keys(deleted))); err != nil {
			s.o.Log.Warn("a stop keeps the facets that were being deleted: it is not sure that the delete holds",
				"event", "facet_delete_not_sure", "root", cell, "epoch", epoch, "facets", len(deleted), logline.Error(err))
			for _, level := range levels(below) {
				if err := together(level); err != nil {
					return callOff(err)
				}
			}
			below = nil
		}
	}
	for _, b := range brought {
		b.Close()
	}
	for _, stream := range below {
		s.o.Replication.DeleteLocal(stream, epoch)
	}
	s.Forget(cell, epoch)
	return nil
}

func levels(streams []string) (levels [][]string) {
	for _, stream := range streams {
		deep := len(place.Above(stream))
		for len(levels) <= deep {
			levels = append(levels, nil)
		}
		levels[deep] = append(levels[deep], stream)
	}
	return levels
}

func bringTogether(ctx context.Context, streams []string, bring func(ctx context.Context, stream string) (Brought, error)) ([]Brought, error) {
	brought := make([]Brought, len(streams))
	group, ctx := errgroup.WithContext(ctx)
	group.SetLimit(broughtAtOnce)
	for i, stream := range streams {
		group.Go(func() error {
			if ctx.Err() != nil {
				return context.Cause(ctx)
			}
			b, err := bring(ctx, stream)
			switch {
			case errors.Is(err, ErrGone):
				return nil
			case err != nil:
				return err
			}
			brought[i] = b
			return nil
		})
	}
	return brought, group.Wait()
}

func (s *Streams) gone(ctx context.Context, cell string, epoch uint64, facets []string) error {
	if err := s.o.Replication.StillOurs(ctx, cell, epoch); err != nil {
		return err
	}
	for _, facet := range facets {
		if err := s.o.Ledger.MarkGone(facet); err != nil {
			return err
		}
	}
	return nil
}

func (s *Streams) toLeave(cell string, epoch uint64) (open []string, leaving places) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r := s.at(cell, epoch)
	if r == nil {
		return nil, nil
	}
	open, leaving = r.open(), places{}
	for _, stream := range open {
		leaving[stream] = r.leaving[stream]
	}
	return open, leaving
}

func (s *Streams) StopRoot(ctx context.Context, cell string, epoch uint64, rootResident bool,
	stopRoot func(context.Context) error, stopFacet func(ctx context.Context, stream string) error) error {
	err := s.awaitOpenings(ctx, cell, epoch)
	if err == nil && rootResident {
		err = stopRoot(ctx)
	}
	if err != nil {
		if rootResident {
			s.Resume(cell, epoch)
		}
		return err
	}
	for _, stream := range s.Stopping(cell, epoch) {
		delay := stopRetryFirst
		for {
			err := stopFacet(ctx, stream)
			if err == nil {
				break
			}
			if errors.Is(err, replicator.ErrEngineLost) {
				return err
			}
			s.o.Log.Warn("a facet stop failed after its root stopped; retrying",
				"root", cell, "epoch", epoch, "facet", stream, logline.Error(err))
			timer := time.NewTimer(delay)
			select {
			case <-timer.C:
			case <-ctx.Done():
				timer.Stop()
				return fmt.Errorf("stop facet %s: %w", stream, errors.Join(context.Cause(ctx), err))
			}
			delay = min(2*delay, stopRetryMax)
		}
		s.Stopped(cell, epoch, stream)
	}
	s.Forget(cell, epoch)
	return nil
}

func (s *Streams) Resume(cell string, epoch uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if r := s.at(cell, epoch); r != nil {
		r.stopping = false
		r.wakeRemover()
	}
}

func (s *Streams) Stopped(cell string, epoch uint64, stream string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if r := s.at(cell, epoch); r != nil {
		s.forget(r, stream)
	}
}

func (s *Streams) Forget(cell string, epoch uint64) {
	s.mu.Lock()
	r := s.at(cell, epoch)
	if r != nil {
		r.end()
		s.places -= len(r.places)
		delete(s.roots, cell)
	}
	s.mu.Unlock()
	if r != nil {
		s.tellEmpty(r, cell)
	}
}
