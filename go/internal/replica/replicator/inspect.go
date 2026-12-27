package replicator

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"

	"github.com/Cell-Objects/mitosis-go/go/internal/history/shelf"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
	"github.com/Cell-Objects/mitosis-go/go/internal/replica/ltxerr"
	"github.com/Cell-Objects/mitosis-go/go/internal/replica/restore"
)

const inspectAttempts = 3

type RestoredSnapshot struct {
	Epoch uint64
	Path  string
	dir   string
}

func (s *RestoredSnapshot) Close() error { return os.RemoveAll(s.dir) }

func (r *Replicator) RestoreSnapshot(ctx context.Context, cell string) outcome.Read[*RestoredSnapshot] {
	ctx, cancel := r.bind(ctx)
	defer cancel()
	if err := os.MkdirAll(r.config.Watch, 0o777); err != nil {
		return outcome.Failed[*RestoredSnapshot]{Err: err}
	}
	dir, err := os.MkdirTemp(r.config.Watch, ".restore-")
	if err != nil {
		return outcome.Failed[*RestoredSnapshot]{Err: err}
	}
	snapshot := &RestoredSnapshot{Path: filepath.Join(dir, databaseName), dir: dir}
	var room shelf.Room
	var found bool
	for left := inspectAttempts; left > 0; left-- {
		room, found, err = outcome.Get(r.shelf(cell).Read(ctx, math.MaxUint64))
		if err == nil && found {
			_, err = restore.FromPlan(ctx, r.shelf(cell).Files(room.List), snapshot.Path, shelf.Plan(room.List), r.downloadsOf(cellKey{cell: cell}))
		}
		if !errors.Is(err, ltxerr.ErrLTXMissing) || ctx.Err() != nil {
			break
		}
	}
	if err != nil || !found {
		if left := snapshot.Close(); left != nil {
			decided(ctx, "inspect.copy_left", cell, 0, "remove_failed", func() any {
				return map[string]any{"path": dir, "err": left.Error()}
			})
		}
		if err != nil {
			return outcome.Failed[*RestoredSnapshot]{Err: fmt.Errorf("restore snapshot of %s: %w", cell, err)}
		}
		return outcome.Absent[*RestoredSnapshot]{}
	}
	snapshot.Epoch = room.Newest
	return outcome.Found[*RestoredSnapshot]{Value: snapshot}
}
