package takeover

import (
	"context"
	"sync"
)

func unordered[T, R any](
	ctx context.Context, held *claim, limit int, items []T,
	work func(context.Context, T) (R, error), each func(R, error) error,
) error {
	type answer struct {
		value R
		err   error
	}
	ctx, cancel := context.WithCancel(ctx)
	var workers sync.WaitGroup
	defer workers.Wait()
	defer cancel()

	queue := make(chan T)
	answers := make(chan answer)
	workers.Go(func() {
		defer close(queue)
		for _, item := range items {
			select {
			case queue <- item:
			case <-ctx.Done():
				return
			}
		}
	})
	for range min(limit, len(items)) {
		workers.Go(func() {
			for item := range queue {
				value, err := work(ctx, item)
				select {
				case answers <- answer{value, err}:
				case <-ctx.Done():
					return
				}
			}
		})
	}
	for range items {
		got, err := await(ctx, held, answers)
		if err != nil {
			return err
		}
		if err := each(got.value, got.err); err != nil {
			return err
		}
	}
	return nil
}
