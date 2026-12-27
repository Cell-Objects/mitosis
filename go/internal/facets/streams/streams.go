package streams

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"slices"
	"sync"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/facets/place"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/parts"
	"github.com/Cell-Objects/mitosis-go/go/internal/replica/replicator"
)

type Replication interface {
	Restore(ctx context.Context, cell string, spec core.RestoreSpec, allowPaged bool) (replicator.Activation, error)
	CloseInPlace(ctx context.Context, cell string, epoch uint64) error
	Discard(cell string, epoch uint64)
	Serves(stream string, epoch uint64) bool
	Proven(ctx context.Context, facet string, epoch uint64) error
	SavedForGood(ctx context.Context, stream string, epoch uint64) error
	StillOurs(ctx context.Context, stream string, epoch uint64) error
	DeleteLocal(cell string, epoch uint64)
	DeleteStreams(ctx context.Context, stream string) error
	FacetsBelow(ctx context.Context, parent string, epoch uint64) ([]place.Number, error)
}

var _ Replication = (*replicator.Replicator)(nil)

type Ledger interface {
	Used(facet string, epoch uint64, created bool) bool
	NoteNew(facet string)
	MarkGone(facet string) error
}

var _ Ledger = (*replicator.Ledger)(nil)

type root struct {
	spec     core.RestoreSpec
	places   map[string]*run
	stopping bool
	leaving  map[string]bool
	life     context.Context
	end      func()
	deletes  [][]deletion
	removing bool
	wake     chan struct{}
	limits   *limits
	empty    emptyFacets
	said     map[string]bool
}

func newRoot(spec core.RestoreSpec) *root {
	life, end := context.WithCancelCause(context.Background())
	return &root{spec: spec, places: map[string]*run{}, leaving: map[string]bool{},
		life: life, end: func() { end(replicator.ErrProofLost) }, wake: make(chan struct{}, 1)}
}

type run struct {
	of      *root
	cancel  context.CancelCauseFunc
	waiting int
	begun   bool
	over    chan struct{}
	err     error
	open    bool
}

type Options struct {
	Replication Replication                            `required:"saves a facet's writes, restores it and deletes it in the bucket"`
	Ledger      Ledger                                 `required:"knows the places that were used, and that are gone"`
	Turns       Turns                                  `required:"bounds the deletes of the node, so that the saves of all rooms get through"`
	Path        func(cell string, epoch uint64) string `required:"says where a facet's database is"`
	Log         *slog.Logger
}

type Streams struct {
	o      Options
	limits *limits

	mu       sync.Mutex
	roots    map[string]*root
	places   int
	toldFull bool
}

func New(o Options) *Streams {
	parts.Must(o)
	if o.Log == nil {
		o.Log = slog.Default()
	}
	return &Streams{o: o, limits: newLimits(openingsOfEngine, proofsOfEngine, listsOfEngine), roots: map[string]*root{}}
}

func (s *Streams) Register(cell string, spec core.RestoreSpec) {
	next := newRoot(spec)
	s.mu.Lock()
	old := s.roots[cell]
	if old != nil {
		old.end()
		for stream, p := range old.stop() {
			next.places[stream] = p
		}
		s.places += len(next.places) - len(old.places)
	}
	s.roots[cell] = next
	s.mu.Unlock()
	if old != nil {
		s.tellEmpty(old, cell)
	}
}

func (r *root) stop() map[string]*run {
	r.stopping = true
	return r.cut(ErrStopping, func(string) bool { return true })
}

func (r *root) cut(why error, which func(stream string) bool) map[string]*run {
	opening := map[string]*run{}
	for stream, p := range r.places {
		if !p.open && which(stream) {
			p.cancel(why)
			opening[stream] = p
		}
	}
	return opening
}

func await(ctx context.Context, openings map[string]*run) error {
	for stream, p := range openings {
		select {
		case <-p.over:
		case <-ctx.Done():
			return fmt.Errorf("the opening of facet %s goes on: %w", stream, context.Cause(ctx))
		}
	}
	return nil
}

func (r *root) shut(stream string) error {
	if r.stopping {
		return ErrStopping
	}
	if r.leaving[stream] {
		return ErrUsed
	}
	for _, above := range place.Above(stream) {
		if r.leaving[above] {
			return ErrParentDeleted
		}
	}
	return nil
}

func (r *root) open() []string {
	var open []string
	for stream, p := range r.places {
		if p.open {
			open = append(open, stream)
		}
	}
	slices.Sort(open)
	return open
}

func (s *Streams) forget(r *root, stream string) {
	if r.places[stream] != nil {
		delete(r.places, stream)
		s.places--
	}
}

func (s *Streams) at(cell string, epoch uint64) *root {
	if r := s.roots[cell]; r != nil && r.spec.Epoch == epoch {
		return r
	}
	return nil
}

func (s *Streams) resident(cell string, epoch uint64) (*root, error) {
	if r := s.at(cell, epoch); r != nil {
		return r, nil
	}
	return nil, fmt.Errorf("%s epoch %d is not resident: %w", cell, epoch, ErrStopping)
}

func (r *root) holds(room, parent string) error {
	if parent == room {
		return nil
	}
	for _, at := range append([]string{parent}, place.Above(parent)...) {
		if r.leaving[at] {
			return ErrParentDeleted
		}
	}
	if p := r.places[parent]; p == nil || !p.open {
		return ErrParentShut
	}
	return nil
}

func numbered(number place.Number, epoch uint64) error {
	switch {
	case number.Epoch == 0:
		return fmt.Errorf("%w: %s", ErrNumber, number)
	case number.Epoch > epoch:
		return fmt.Errorf("%w: %s is of a later epoch than %d", ErrNumber, number, epoch)
	}
	return nil
}

func (s *Streams) runs(room string, epoch uint64, facet string) error {
	if s.o.Replication.Serves(room, epoch) {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	r, err := s.resident(room, epoch)
	if err == nil {
		err = r.shut(facet)
	}
	if err == nil {
		err = replicator.ErrProofLost
	}
	return err
}

func (s *Streams) Open(ctx context.Context, room string, epoch uint64, parent string, number place.Number) (path, facet string, err error) {
	if err := ctx.Err(); err != nil {
		return "", "", context.Cause(ctx)
	}
	if err := numbered(number, epoch); err != nil {
		return "", "", err
	}
	facet = place.Of(parent, number)
	if place.Depth(facet) > deepest {
		return "", "", fmt.Errorf("facet %s: %w", facet, ErrTooDeep)
	}
	path = s.o.Path(facet, epoch)
	for {
		if err := s.runs(room, epoch, facet); err != nil {
			return "", "", fmt.Errorf("facet %s: %w", facet, err)
		}
		s.mu.Lock()
		r, p, err := s.opening(ctx, room, epoch, parent, number, path)
		open := err == nil && p.open
		if err == nil {
			p.waiting++
		}
		s.mu.Unlock()
		if err != nil {
			s.tellFull(room, epoch, err)
			return "", "", fmt.Errorf("facet %s: %w", facet, err)
		}
		if open {
			if s.o.Replication.Serves(facet, epoch) {
				return path, facet, nil
			}
			if s.lists(room, epoch, facet) {
				return "", "", fmt.Errorf("facet %s: %w", facet, replicator.ErrProofLost)
			}
			continue
		}
		select {
		case <-p.over:
		case <-ctx.Done():
			s.leaves(p)
			return "", "", context.Cause(ctx)
		}
		if p.of != r || errors.Is(p.err, errNobodyWaits) {
			continue
		}
		if p.err != nil {
			if err := s.runs(room, epoch, facet); errors.Is(err, replicator.ErrProofLost) {
				return "", "", fmt.Errorf("facet %s: %w: %w", facet, err, p.err)
			}
			return "", "", p.err
		}
		return path, facet, nil
	}
}

var errNobodyWaits = errors.New("nobody waits for the opening any more")

func (s *Streams) leaves(p *run) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if p.waiting--; p.waiting == 0 && !p.begun {
		p.cancel(errNobodyWaits)
	}
}

func (s *Streams) opening(ctx context.Context, room string, epoch uint64, parent string, number place.Number, path string) (*root, *run, error) {
	r, err := s.resident(room, epoch)
	if err != nil {
		return nil, nil, err
	}
	facet := place.Of(parent, number)
	if err := r.shut(facet); err != nil {
		return nil, nil, err
	}
	if err := r.holds(room, parent); err != nil {
		return nil, nil, err
	}
	if p := r.places[facet]; p != nil {
		return r, p, nil
	}
	created := number.Epoch == epoch && !r.spec.ResumeLocal
	if s.o.Ledger.Used(facet, epoch, created) {
		return nil, nil, ErrUsed
	}
	if err := s.hasRoom(r); err != nil {
		return nil, nil, err
	}
	if number.Epoch == epoch {
		s.o.Ledger.NoteNew(facet)
	}
	opening, cancel := context.WithCancelCause(context.WithoutCancel(ctx))
	p := &run{of: r, cancel: cancel, over: make(chan struct{})}
	r.places[facet] = p
	s.places++
	spec := r.spec
	spec.Fresh = created
	go s.start(opening, p, room, facet, path, spec, number.Epoch < epoch)
	return r, p, nil
}

func (s *Streams) lists(room string, epoch uint64, facet string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	r := s.at(room, epoch)
	return r != nil && r.places[facet] != nil && r.places[facet].open
}

func (s *Streams) Prove(ctx context.Context, room string, epoch uint64, facet string) error {
	s.mu.Lock()
	r := s.at(room, epoch)
	s.mu.Unlock()
	if r == nil || !s.lists(room, epoch, facet) {
		return fmt.Errorf("facet %s: %w", facet, ErrShut)
	}
	ctx, cancel := r.while(ctx)
	defer cancel()
	done, err := s.turn(ctx, r, aProof)
	if err == nil {
		err = s.o.Replication.Proven(ctx, facet, epoch)
		done()
	}
	if errors.Is(err, replicator.ErrProofLost) && !s.lists(room, epoch, facet) {
		return fmt.Errorf("facet %s: %w", facet, ErrShut)
	}
	return err
}

func (r *root) while(ctx context.Context) (context.Context, func()) {
	ctx, cancel := context.WithCancelCause(ctx)
	stop := context.AfterFunc(r.life, func() { cancel(context.Cause(r.life)) })
	return ctx, func() { stop(); cancel(nil) }
}

func (s *Streams) List(ctx context.Context, room string, epoch uint64, parent string) ([]place.Number, error) {
	s.mu.Lock()
	r, err := s.resident(room, epoch)
	if err == nil {
		err = r.holds(room, parent)
	}
	s.mu.Unlock()
	if err != nil {
		return nil, fmt.Errorf("the facets of %s: %w", parent, err)
	}
	ctx, cancel := r.while(ctx)
	defer cancel()
	var numbers []place.Number
	done, err := s.turn(ctx, r, aList)
	if err == nil {
		numbers, err = s.o.Replication.FacetsBelow(ctx, parent, epoch)
		done()
	}
	if err != nil && r.life.Err() != nil {
		return nil, fmt.Errorf("the facets of %s: %w", parent, ErrStopping)
	}
	return numbers, err
}

func (s *Streams) FirstTime(room string, epoch uint64, what string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	r := s.at(room, epoch)
	if r == nil || r.said[what] {
		return false
	}
	if r.said == nil {
		r.said = map[string]bool{}
	}
	r.said[what] = true
	return true
}

const deepest = 3

var (
	ErrStopping      = errors.New("the room is stopping")
	ErrUsed          = errors.New("the place was used before")
	ErrParentDeleted = errors.New("its parent was deleted")
	ErrParentShut    = errors.New("its parent is not open")
	ErrShut          = errors.New("the facet is not open")
	ErrNumber        = errors.New("not a facet's number")
	ErrTooDeep       = errors.New("facets lie at most three deep")
	ErrTooMany       = errors.New("too many facets of this object are open")
	ErrServerFull    = errors.New("too many facets of this server are open")
)

func (s *Streams) start(ctx context.Context, p *run, cell, stream, path string, spec core.RestoreSpec, known bool) {
	defer close(p.over)
	defer p.cancel(nil)
	epoch := spec.Epoch
	restored, err := s.inTurn(ctx, p, spec, stream, path)
	p.err = err

	s.mu.Lock()
	shut := p.of.shut(stream)
	p.open = p.err == nil && shut == nil
	if p.open && known && !restored {
		s.openedEmpty(p.of, cell, stream)
	}
	s.mu.Unlock()
	if p.open {
		return
	}
	if p.err == nil {
		s.o.Replication.Discard(stream, epoch)
		p.err = errLate
	}
	why := context.Cause(ctx)
	if shut != nil {
		why = shut
	}
	switch {
	case why == nil:
	case errors.Is(why, errNobodyWaits):
		p.err = why
	case errors.Is(why, ErrStopping):
		p.err = fmt.Errorf("%s epoch %d stopped while its facet opened: %w: %w", cell, epoch, why, p.err)
	default:
		p.err = fmt.Errorf("the facet was deleted while it opened: %w: %w", why, p.err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if r := s.roots[cell]; r != nil && r.places[stream] == p {
		s.forget(r, stream)
	}
}

var errLate = errors.New("it was open by then, and is closed again")

type emptyFacets struct {
	count, told int
	first       []string
}

const (
	emptyGathers = 10 * time.Second
	emptyNamed   = 5
)

func (s *Streams) openedEmpty(r *root, room, facet string) {
	if len(r.empty.first) < emptyNamed {
		r.empty.first = append(r.empty.first, facet)
	}
	if r.empty.count++; r.empty.count > 1 {
		return
	}
	time.AfterFunc(emptyGathers, func() { s.tellEmpty(r, room) })
}

func (s *Streams) tellEmpty(r *root, room string) {
	s.mu.Lock()
	empty := r.empty
	r.empty.told = empty.count
	s.mu.Unlock()
	if empty.count > empty.told {
		s.o.Log.Warn("living facets of an earlier epoch have no saves, and opened empty",
			"event", "facet_opened_empty", "room", room, "epoch", r.spec.Epoch, "facets", empty.count, "first", empty.first)
	}
}

func (s *Streams) inTurn(ctx context.Context, p *run, spec core.RestoreSpec, stream, path string) (restored bool, err error) {
	if !spec.Fresh {
		done, err := s.turn(ctx, p.of, anOpening)
		if err != nil {
			return false, err
		}
		defer done()
	}
	s.mu.Lock()
	p.begun = true
	s.mu.Unlock()
	return s.restore(ctx, spec, stream, path)
}

func (s *Streams) restore(ctx context.Context, spec core.RestoreSpec, stream, path string) (restored bool, err error) {
	if _, err := os.Stat(path); spec.ResumeLocal && err != nil {
		spec.ResumeLocal = false
	}
	if err := s.o.Replication.CloseInPlace(ctx, stream, spec.Epoch); err != nil {
		return false, err
	}
	activation, err := s.o.Replication.Restore(ctx, stream, spec, false)
	if err != nil {
		return false, err
	}
	if activation.Path != path {
		s.o.Replication.Discard(stream, spec.Epoch)
		return false, fmt.Errorf("replication restored %s instead of %s", activation.Path, path)
	}
	return activation.Restored, nil
}

func (s *Streams) Resident(cell string, epoch uint64) []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if r := s.at(cell, epoch); r != nil {
		return r.open()
	}
	return nil
}
