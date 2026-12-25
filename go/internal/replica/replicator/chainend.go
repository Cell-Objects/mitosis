package replicator

import (
	"context"
	"errors"

	"github.com/Cell-Objects/mitosis-go/go/internal/history/contents"
)

func (r *Replicator) ChainEnd(ctx context.Context, cell string, epoch uint64) (uint64, error) {
	list, err := r.shelf(cell).Folder(ctx, epoch)
	if missing, ok := errors.AsType[contents.Missing](err); ok {
		return missing.Save - 1, nil
	}
	return list.UpTo, err
}
