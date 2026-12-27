package actorport

import (
	"context"
	"errors"
	"sync"

	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/facets/place"
	"github.com/Cell-Objects/mitosis-go/go/internal/facets/streams"
	"github.com/Cell-Objects/mitosis-go/go/internal/replica/replicator"
)

type Replication interface {
	Restore(ctx context.Context, cell string, spec core.RestoreSpec, allowPaged bool) (replicator.Activation, error)
	LocalCells() ([]core.LocalCell, error)
	Resident(cell string, epoch uint64) bool
	GivenUp(room string, epoch uint64) bool
	Hydrated(cell string, epoch uint64)
	AwaitDurable(ctx context.Context, cell string, epoch, position uint64) (uint64, core.ProofSource, error)
	HandoffGate(ctx context.Context, cell string, epoch uint64, revocable bool) error
	BringToEvict(ctx context.Context, cell string, epoch uint64, preserveLocal bool, abandon *replicator.Abandon) (*replicator.Brought, error)
	BringToRelease(ctx context.Context, cell string, epoch uint64) (*replicator.Brought, error)
	BringUnstarted(ctx context.Context, cell string, epoch uint64) (*replicator.Brought, error)
	CloseInPlace(ctx context.Context, cell string, epoch uint64) error
	Discard(cell string, epoch uint64)
	Serves(stream string, epoch uint64) bool
	Proven(ctx context.Context, facet string, epoch uint64) error
	SavedForGood(ctx context.Context, stream string, epoch uint64) error
	StillOurs(ctx context.Context, stream string, epoch uint64) error
	DeleteLocal(cell string, epoch uint64)
	DeleteStreams(ctx context.Context, stream string) error
	FacetsBelow(ctx context.Context, parent string, epoch uint64) ([]place.Number, error)
	Ledger() *replicator.Ledger
	Settle(ctx context.Context)
	Close(ctx context.Context) error
}

var _ Replication = (*replicator.Replicator)(nil)

var ErrNoEngine = errors.New("no cell engine is running")

type Slot struct {
	replace sync.Mutex

	mu      sync.Mutex
	current Replication
	serial  uint64
}

var _ streams.Replication = (*Slot)(nil)

func NewSlot() *Slot { return new(Slot) }

func (s *Slot) get() (Replication, uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.current == nil {
		return nil, s.serial, ErrNoEngine
	}
	return s.current, s.serial, nil
}

func (s *Slot) swap(next Replication) (old Replication) {
	s.mu.Lock()
	defer s.mu.Unlock()
	old, s.current = s.current, next
	s.serial++
	return old
}

func (s *Slot) Replace(ctx context.Context, build func(ledger *replicator.Ledger) Replication) error {
	s.replace.Lock()
	defer s.replace.Unlock()
	var ledger *replicator.Ledger
	var err error
	if old := s.swap(nil); old != nil {
		err = old.Close(ctx)
		ledger = old.Ledger()
	}
	s.swap(build(ledger))
	return err
}

func (s *Slot) Close(ctx context.Context) error {
	s.replace.Lock()
	defer s.replace.Unlock()
	if old := s.swap(nil); old != nil {
		return old.Close(ctx)
	}
	return nil
}

func (s *Slot) Restore(ctx context.Context, cell string, spec core.RestoreSpec, allowPaged bool) (replicator.Activation, error) {
	r, _, err := s.get()
	if err != nil {
		return replicator.Activation{}, err
	}
	return r.Restore(ctx, cell, spec, allowPaged)
}

func (s *Slot) Discard(cell string, epoch uint64) {
	if r, _, err := s.get(); err == nil {
		r.Discard(cell, epoch)
	}
}

func (s *Slot) CloseInPlace(ctx context.Context, cell string, epoch uint64) error {
	r, _, err := s.get()
	if err != nil {
		return err
	}
	return r.CloseInPlace(ctx, cell, epoch)
}

func (s *Slot) Serves(stream string, epoch uint64) bool {
	r, _, err := s.get()
	return err == nil && r.Serves(stream, epoch)
}

func (s *Slot) Proven(ctx context.Context, facet string, epoch uint64) error {
	r, _, err := s.get()
	if err != nil {
		return err
	}
	return r.Proven(ctx, facet, epoch)
}

func (s *Slot) SavedForGood(ctx context.Context, stream string, epoch uint64) error {
	r, _, err := s.get()
	if err != nil {
		return err
	}
	return r.SavedForGood(ctx, stream, epoch)
}

func (s *Slot) StillOurs(ctx context.Context, stream string, epoch uint64) error {
	r, _, err := s.get()
	if err != nil {
		return err
	}
	return r.StillOurs(ctx, stream, epoch)
}

func (s *Slot) DeleteLocal(cell string, epoch uint64) {
	if r, _, err := s.get(); err == nil {
		r.DeleteLocal(cell, epoch)
	}
}

func (s *Slot) DeleteStreams(ctx context.Context, stream string) error {
	r, _, err := s.get()
	if err != nil {
		return err
	}
	return r.DeleteStreams(ctx, stream)
}

func (s *Slot) FacetsBelow(ctx context.Context, parent string, epoch uint64) ([]place.Number, error) {
	r, _, err := s.get()
	if err != nil {
		return nil, err
	}
	return r.FacetsBelow(ctx, parent, epoch)
}

func (s *Slot) Hydrated(cell string, epoch uint64) {
	if r, _, err := s.get(); err == nil {
		r.Hydrated(cell, epoch)
	}
}
