package ordered

import (
	"context"
	"sync"
)

type result[T any] struct {
	value T
	err   error
}

func Collect[T any](ctx context.Context, n, width int, fn func(ctx context.Context, i int) (T, error)) ([]T, error) {
	ctx, cancel := context.WithCancel(ctx)
	var running sync.WaitGroup
	defer running.Wait()
	defer cancel()

	results := make([]chan result[T], n)
	start := func(i int) {
		results[i] = make(chan result[T], 1)
		running.Go(func() {
			value, err := fn(ctx, i)
			results[i] <- result[T]{value, err}
		})
	}
	for i := 0; i < min(width, n); i++ {
		start(i)
	}
	values := make([]T, 0, n)
	for i := 0; i < n; i++ {
		r := <-results[i]
		if r.err != nil {
			return nil, r.err
		}
		values = append(values, r.value)
		if i+width < n {
			start(i + width)
		}
	}
	return values, nil
}
