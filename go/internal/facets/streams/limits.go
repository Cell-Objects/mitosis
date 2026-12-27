package streams

import (
	"context"
	"errors"

	"golang.org/x/sync/semaphore"
)

const (
	openingsOfRoom   = 16
	openingsOfEngine = 32
	proofsOfRoom     = 256
	proofsOfEngine   = 2048
	listsOfRoom      = 4
	listsOfEngine    = 16
)

const (
	openOfRoom   = 1000
	openOfEngine = 4000
)

func (s *Streams) tellFull(room string, epoch uint64, err error) {
	const more = "an application can open no more facets; the log says it once"
	switch {
	case errors.Is(err, ErrTooMany):
		if s.FirstTime(room, epoch, "full") {
			s.o.Log.Warn("a room has as many facets open as it may; "+more, "event", "facets_of_room_full", "room", room, "epoch", epoch, "open", openOfRoom)
		}
	case errors.Is(err, ErrServerFull):
		s.mu.Lock()
		told, open, rooms := s.toldFull, s.places, 0
		s.toldFull = true
		for _, r := range s.roots {
			rooms += min(len(r.places), 1)
		}
		s.mu.Unlock()
		if !told {
			s.o.Log.Warn("the rooms of an engine have as many facets open as they may together; "+more, "event", "facets_of_engine_full", "open", open, "rooms", rooms)
		}
	}
}

type limits struct{ openings, proofs, lists *semaphore.Weighted }

func newLimits(openings, proofs, lists int64) *limits {
	return &limits{semaphore.NewWeighted(openings), semaphore.NewWeighted(proofs), semaphore.NewWeighted(lists)}
}

func (s *Streams) turn(ctx context.Context, r *root, kind func(*limits) *semaphore.Weighted) (done func(), err error) {
	s.mu.Lock()
	if r.limits == nil {
		r.limits = newLimits(openingsOfRoom, proofsOfRoom, listsOfRoom)
	}
	room, engine := kind(r.limits), kind(s.limits)
	s.mu.Unlock()
	if room.Acquire(ctx, 1) != nil {
		return nil, context.Cause(ctx)
	}
	if engine.Acquire(ctx, 1) != nil {
		room.Release(1)
		return nil, context.Cause(ctx)
	}
	return func() { engine.Release(1); room.Release(1) }, nil
}

func anOpening(l *limits) *semaphore.Weighted { return l.openings }
func aProof(l *limits) *semaphore.Weighted    { return l.proofs }
func aList(l *limits) *semaphore.Weighted     { return l.lists }

func (s *Streams) hasRoom(r *root) error {
	switch {
	case len(r.places) >= openOfRoom:
		return ErrTooMany
	case s.places >= openOfEngine:
		return ErrServerFull
	}
	return nil
}
