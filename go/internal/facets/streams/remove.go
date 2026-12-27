package streams

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/facets/place"
	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
	"github.com/Cell-Objects/mitosis-go/go/internal/replica/replicator"
	"github.com/Cell-Objects/mitosis-go/go/internal/testhooks"
)

const (
	removeRetryFirst = time.Second
	removeRetryMax   = time.Minute
)

const removesAtOnce = 16

type Turns chan struct{}

func NewTurns() Turns { return make(Turns, removesAtOnce) }

func (t Turns) take(ctx context.Context, request func(ctx context.Context) error) error {
	select {
	case t <- struct{}{}:
	case <-ctx.Done():
		return context.Cause(ctx)
	}
	defer func() { <-t }()
	return request(ctx)
}

const deletesAtOnce = 500

type deletion struct {
	parent, facet string
	fact          bool
	gone          bool
}

func (s *Streams) Delete(room string, epoch uint64, parent string, numbers []place.Number) error {
	facets := make([]string, len(numbers))
	for i, number := range numbers {
		if err := numbered(number, epoch); err != nil {
			return fmt.Errorf("delete facets of %s: %w", parent, err)
		}
		facets[i] = place.Of(parent, number)
	}
	r, openings, err := s.leave(room, epoch, parent, facets)
	if err != nil {
		return fmt.Errorf("delete facets of %s: %w", parent, err)
	}
	if len(facets) == 0 {
		return nil
	}
	taken := make([]deletion, len(facets))
	for i, facet := range facets {
		taken[i] = deletion{parent: parent, facet: facet}
	}
	if len(openings) == 0 {
		s.hand(r, room, taken)
		return nil
	}
	go func() {
		if await(r.life, openings) == nil {
			s.hand(r, room, taken)
		}
	}()
	return nil
}

func (s *Streams) leave(room string, epoch uint64, parent string, facets []string) (*root, map[string]*run, error) {
	s.mu.Lock()
	r, err := s.resident(room, epoch)
	if err == nil {
		err = r.holds(room, parent)
	}
	s.mu.Unlock()
	if err != nil {
		return nil, nil, err
	}
	for some := range slices.Chunk(facets, deletesAtOnce) {
		s.mu.Lock()
		for _, facet := range some {
			r.leaving[facet] = true
		}
		s.mu.Unlock()
	}
	deleted := placesOf(facets)
	s.mu.Lock()
	defer s.mu.Unlock()
	return r, r.cut(ErrUsed, deleted.cover), nil
}

type places map[string]bool

func placesOf(streams []string) places {
	set := make(places, len(streams))
	for _, stream := range streams {
		set[stream] = true
	}
	return set
}

func (p places) cover(stream string) bool {
	return p[stream] || slices.ContainsFunc(place.Above(stream), func(above string) bool { return p[above] })
}

func (s *Streams) hand(r *root, room string, taken []deletion) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r.deletes = append(r.deletes, taken)
	if r.removing {
		r.wakeRemover()
		return
	}
	r.removing = true
	go s.remove(r, room)
}

func (r *root) wakeRemover() {
	select {
	case r.wake <- struct{}{}:
	default:
	}
}

func (s *Streams) remove(r *root, room string) {
	var left []deletion
	for delay := removeRetryFirst; ; {
		s.mu.Lock()
		more, stopping := r.deletes, r.stopping
		r.deletes, r.removing = nil, len(left)+len(more) > 0
		over := !r.removing
		s.mu.Unlock()
		if over {
			return
		}
		left = joined(left, more)
		var pause <-chan time.Time
		if !stopping {
			if !s.o.Replication.Serves(room, r.spec.Epoch) {
				s.o.Log.Info("the run of a room is over, and its deletes with it; the next owner sweeps",
					"event", "facet_deletes_ended", "room", room, "epoch", r.spec.Epoch, "facets", len(left))
				return
			}
			forward := false
			if left, forward = s.round(r, room, left); len(left) == 0 {
				continue
			}
			if forward {
				delay = removeRetryFirst
			}
			pause = time.After(delay)
			delay = min(2*delay, removeRetryMax)
		}
		select {
		case <-pause:
		case <-r.wake:
		case <-r.life.Done():
			return
		}
	}
}

func joined(left []deletion, more [][]deletion) []deletion {
	if len(more) == 0 {
		return left
	}
	waits := places{}
	for _, d := range left {
		waits[d.facet] = true
	}
	for _, d := range slices.Concat(more...) {
		if !waits[d.facet] {
			waits[d.facet] = true
			left = append(left, d)
		}
	}
	return left
}

func (s *Streams) round(r *root, room string, left []deletion) (again []deletion, forward bool) {
	var problem error
	var at string
	dropped := 0
	fails := func(d deletion, stream string, err error) {
		if errors.Is(err, replicator.ErrNotOurs) || errors.Is(err, replicator.ErrProofLost) {
			dropped++
		} else {
			again = append(again, d)
		}
		if problem == nil && !errors.Is(err, ErrStopping) {
			problem, at = err, stream
		}
	}

	saved := map[string]error{}
	var facts, gone []deletion
	for _, d := range left {
		if d.gone {
			gone = append(gone, d)
			continue
		}
		if !d.fact {
			err, asked := saved[d.parent]
			if !asked {
				testhooks.Pause("facet.deleting", room, nil)
				err = s.o.Turns.take(r.life, func(ctx context.Context) error {
					return s.o.Replication.SavedForGood(ctx, d.parent, r.spec.Epoch)
				})
				saved[d.parent] = err
			}
			if err != nil {
				fails(d, d.parent, err)
				continue
			}
			d.fact, forward = true, true
		}
		facts = append(facts, d)
	}
	if len(facts) > 0 {
		testhooks.Pause("facet.fact", room, nil)
	}
	for some := range slices.Chunk(facts, deletesAtOnce) {
		err := s.goes(r, some)
		for _, d := range some {
			if err != nil {
				fails(d, d.facet, err)
				continue
			}
			d.gone = true
			gone = append(gone, d)
		}
	}
	if len(gone) > 0 {
		testhooks.Pause("facet.gone", room, nil)
	}
	for _, d := range gone {
		err := s.o.Turns.take(r.life, func(ctx context.Context) error { return s.o.Replication.DeleteStreams(ctx, d.facet) })
		if err != nil {
			fails(d, d.facet, err)
			continue
		}
		forward = true
	}
	if problem != nil && r.life.Err() == nil {
		s.o.Log.Warn("deletes of facets failed", "event", "facet_delete_failed", "room", room, "epoch", r.spec.Epoch,
			"again", len(again), "dropped", dropped, "first", at, logline.Error(problem))
	}
	return again, forward
}

func (s *Streams) goes(r *root, facts []deletion) error {
	facets := make(places, len(facts))
	for _, d := range facts {
		facets[d.facet] = true
	}
	s.mu.Lock()
	if r.stopping {
		s.mu.Unlock()
		return ErrStopping
	}
	for _, d := range facts {
		if err := s.o.Ledger.MarkGone(d.facet); err != nil {
			s.mu.Unlock()
			return err
		}
	}
	closing := slices.DeleteFunc(r.open(), func(stream string) bool { return !facets.cover(stream) })
	for _, stream := range closing {
		s.forget(r, stream)
	}
	s.mu.Unlock()
	for _, stream := range closing {
		s.o.Replication.DeleteLocal(stream, r.spec.Epoch)
	}
	return nil
}
