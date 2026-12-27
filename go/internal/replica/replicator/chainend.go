package replicator

import (
	"context"
	"errors"
	"math"

	"github.com/Cell-Objects/mitosis-go/go/internal/history/contents"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
)

func (r *Replicator) ChainEnd(ctx context.Context, cell string, epoch uint64) (uint64, error) {
	mark, marked, err := outcome.Get(r.RetiredMark(ctx, cell))
	if err != nil {
		if mark, marked, err = outcome.Get(r.shelf(cell).Mark(ctx)); err != nil {
			return 0, err
		}
	}
	if marked && epoch < mark {
		return math.MaxUint64, nil
	}
	list, err := r.shelf(cell).Folder(ctx, epoch)
	if missing, ok := errors.AsType[contents.Missing](err); ok {
		return missing.Save - 1, nil
	}
	return list.UpTo, err
}
