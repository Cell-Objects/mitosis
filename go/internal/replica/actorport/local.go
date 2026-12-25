package actorport

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"

	"github.com/Cell-Objects/mitosis-go/go/internal/actor"
	"github.com/Cell-Objects/mitosis-go/go/internal/core"
)

type Roots interface {
	Register(cell string, spec core.RestoreSpec)
	Stopping(cell string, epoch uint64) []string
	Forget(cell string, epoch uint64)
}

var ErrNoLocalReload = errors.New("local reload requires replication")

type Local struct {
	root  string
	roots Roots

	mu     sync.Mutex
	epochs map[string]uint64
}

var _ actor.Replica = (*Local)(nil)

func NewLocal(root string, roots Roots) *Local {
	return &Local{root: root, roots: roots, epochs: map[string]uint64{}}
}

func (l *Local) path(cell string) (string, error) {
	if !filepath.IsLocal(filepath.FromSlash(cell)) {
		return "", fmt.Errorf("cell scope %q is not a path below the data directory", cell)
	}
	return Path(l.root, cell, 1), nil
}

func (l *Local) resident(cell string, epoch uint64) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	at, ok := l.epochs[cell]
	return ok && at == epoch
}

func (l *Local) LocalCells(context.Context) ([]core.LocalCell, error) {
	return nil, ErrNoLocalReload
}

func (l *Local) Restore(_ context.Context, cell string, spec core.RestoreSpec) (core.RestoreOutcome, error) {
	path, err := l.path(cell)
	if err != nil {
		return core.RestoreOutcome{}, err
	}
	if l.roots != nil {
		l.roots.Register(cell, spec)
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o777); err != nil {
		return core.RestoreOutcome{}, fmt.Errorf("create cell data directory: %w", err)
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.epochs[cell] = spec.Epoch
	return core.RestoreOutcome{}, nil
}

func (l *Local) Storage(cell string, epoch uint64) (Storage, error) {
	if !l.resident(cell, epoch) {
		return Storage{}, notResident(cell, epoch)
	}
	path, err := l.path(cell)
	return Storage{Path: path, Unreplicated: true}, err
}

func (l *Local) EnsureDurable(_ context.Context, cell string, epoch uint64, _ bool) error {
	if !l.resident(cell, epoch) {
		return notResident(cell, epoch)
	}
	return nil
}

func (l *Local) AwaitDurable(_ context.Context, cell string, epoch, position uint64) (uint64, core.ProofSource, error) {
	if !l.resident(cell, epoch) {
		return 0, 0, notResident(cell, epoch)
	}
	return position, core.ProofSourceFleet, nil
}

func (l *Local) LostItsProof(string, uint64) bool { return false }

func (l *Local) Close(_ context.Context, request actor.CloseRequest) error {
	if l.roots != nil {
		l.roots.Stopping(request.Cell, request.Epoch)
		l.roots.Forget(request.Cell, request.Epoch)
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if at, ok := l.epochs[request.Cell]; ok && at == request.Epoch {
		delete(l.epochs, request.Cell)
	}
	return nil
}
