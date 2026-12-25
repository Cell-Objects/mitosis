package facets

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/parts"
	"github.com/Cell-Objects/mitosis-go/go/internal/replica/replicator"
)

const (
	stopRetryFirst = 50 * time.Millisecond
	stopRetryMax   = 5 * time.Second
)

func Cell(root string, names []string) string {
	var b strings.Builder
	b.WriteString(root)
	for _, name := range names {
		sum := sha256.Sum256([]byte(name))
		fmt.Fprintf(&b, "/facets/%x", sum[:16])
	}
	return b.String()
}

func IsCell(cell string) bool { return strings.Contains(cell, "/facets/") }

type Replication interface {
	Restore(ctx context.Context, cell string, spec core.RestoreSpec, allowPaged bool) (replicator.Activation, error)
	Discard(cell string, epoch uint64)
	DeleteLocal(cell string, epoch uint64)
	DeleteStreams(ctx context.Context, stream string) error
}

var _ Replication = (*replicator.Replicator)(nil)

type root struct {
	spec     core.RestoreSpec
	streams  map[string]bool
	stopping bool
	opening  chan struct{}
}

type Options struct {
	Replication Replication                            `required:"saves a facet's writes, restores it and deletes it in the bucket"`
	Path        func(cell string, epoch uint64) string `required:"says where a facet's database is"`
}

type Streams struct {
	o Options

	mu    sync.Mutex
	roots map[string]*root
}

func New(o Options) *Streams {
	parts.Must(o)
	return &Streams{o: o, roots: map[string]*root{}}
}

func (s *Streams) Register(cell string, spec core.RestoreSpec) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.roots[cell] = &root{spec: spec, streams: map[string]bool{}, opening: make(chan struct{}, 1)}
}

func (s *Streams) at(cell string, epoch uint64) *root {
	if r := s.roots[cell]; r != nil && r.spec.Epoch == epoch {
		return r
	}
	return nil
}

func (s *Streams) serving(cell string, epoch uint64) (*root, error) {
	if r := s.at(cell, epoch); r != nil && !r.stopping {
		return r, nil
	}
	return nil, fmt.Errorf("%s epoch %d is not resident", cell, epoch)
}

func (s *Streams) isOpen(cell string, epoch uint64, stream string) (r *root, open bool, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if r, err = s.serving(cell, epoch); err != nil {
		return nil, false, err
	}
	return r, r.streams[stream], nil
}

func (s *Streams) Open(ctx context.Context, cell string, epoch uint64, names []string) (path string, restored bool, err error) {
	stream := Cell(cell, names)
	path = s.o.Path(stream, epoch)
	r, open, err := s.isOpen(cell, epoch, stream)
	if err != nil || open {
		return path, false, err
	}
	opening := r.opening
	select {
	case opening <- struct{}{}:
		defer func() { <-opening }()
	case <-ctx.Done():
		return "", false, context.Cause(ctx)
	}
	r, open, err = s.isOpen(cell, epoch, stream)
	if err != nil || open {
		return path, false, err
	}

	spec := r.spec
	if _, err := os.Stat(path); spec.ResumeLocal && err != nil {
		spec.ResumeLocal = false
	}
	activation, err := s.o.Replication.Restore(ctx, stream, spec, false)
	if err != nil {
		return "", false, err
	}
	if activation.Path != path {
		s.o.Replication.Discard(stream, epoch)
		return "", false, fmt.Errorf("replication restored %s instead of %s", activation.Path, path)
	}

	s.mu.Lock()
	r, err = s.serving(cell, epoch)
	if err == nil {
		r.streams[stream] = true
	}
	s.mu.Unlock()
	if err != nil {
		s.o.Replication.Discard(stream, epoch)
		return "", false, fmt.Errorf("%s epoch %d stopped while its facet opened", cell, epoch)
	}
	return path, activation.Restored, nil
}

func (s *Streams) Delete(ctx context.Context, cell string, epoch uint64, names []string) error {
	stream := Cell(cell, names)
	s.mu.Lock()
	r, err := s.serving(cell, epoch)
	var doomed []string
	if err == nil {
		for _, open := range slices.Sorted(maps.Keys(r.streams)) {
			if open == stream || strings.HasPrefix(open, stream+"/") {
				doomed = append(doomed, open)
				delete(r.streams, open)
			}
		}
	}
	s.mu.Unlock()
	if err != nil {
		return err
	}
	for _, open := range doomed {
		s.o.Replication.DeleteLocal(open, epoch)
	}
	return s.o.Replication.DeleteStreams(ctx, stream)
}

func (s *Streams) Stopping(cell string, epoch uint64) []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	r := s.at(cell, epoch)
	if r == nil {
		return nil
	}
	r.stopping = true
	return slices.Sorted(maps.Keys(r.streams))
}

func (s *Streams) StopRoot(ctx context.Context, cell string, epoch uint64, rootResident bool,
	stopRoot func(context.Context) error, stopFacet func(ctx context.Context, stream string) error) error {
	s.Stopping(cell, epoch)
	if rootResident {
		if err := stopRoot(ctx); err != nil {
			s.Resume(cell, epoch)
			return err
		}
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
			slog.Warn("a facet stop failed after its root stopped; retrying",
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
	}
}

func (s *Streams) Resident(cell string, epoch uint64) []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if r := s.at(cell, epoch); r != nil {
		return slices.Sorted(maps.Keys(r.streams))
	}
	return nil
}

func (s *Streams) Stopped(cell string, epoch uint64, stream string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if r := s.at(cell, epoch); r != nil {
		delete(r.streams, stream)
	}
}

func (s *Streams) Forget(cell string, epoch uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.at(cell, epoch) != nil {
		delete(s.roots, cell)
	}
}
