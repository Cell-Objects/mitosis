package takeover

import (
	"context"
	"fmt"

	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
	"github.com/Cell-Objects/mitosis-go/go/internal/nodelog/recovery"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
)

func (r *Recoverer) loadProgress(ctx context.Context, held *claim) (*recovery.Progress, error) {
	progress := recovery.NewProgress(held.dead)
	listed, err := hinted(ctx, r.Clock, func(ctx context.Context) ([]recovery.Bundle, error) {
		return r.Bucket.List(ctx, progress.Prefix())
	})
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if err != nil {
		r.Log.Warn("recovery checkpoints unavailable; checking cell coverage", "session", held.dead, logline.Error(err))
		return progress, nil
	}
	type checkpoint struct {
		key  string
		body []byte
	}
	unusable := false
	err = unordered(ctx, held, uploadConcurrency, listed,
		func(ctx context.Context, object recovery.Bundle) (checkpoint, error) {
			body, err := hinted(ctx, r.Clock, func(ctx context.Context) ([]byte, error) {
				body, found, err := outcome.Get(r.Bucket.Get(ctx, object.Key))
				if err == nil && !found {
					err = errDisappeared
				}
				return body, err
			})
			return checkpoint{object.Key, body}, err
		},
		func(got checkpoint, err error) error {
			if err := held.beat(ctx); err != nil {
				return err
			}
			if err == nil {
				err = progress.Absorb(got.key, got.body)
			}
			if err != nil {
				r.Log.Warn("recovery checkpoint unavailable; checking remaining cell coverage", "key", got.key, logline.Error(err))
				unusable = true
				return err
			}
			return nil
		})
	if err != nil && !unusable {
		return nil, err
	}
	return progress, nil
}

func (r *Recoverer) completed(ctx context.Context, held *claim, progress *recovery.Progress, cell recovery.CoveredCell) {
	checkpoint, ready := progress.Completed(cell)
	if !ready {
		return
	}
	_, err := hinted(ctx, r.Clock, func(ctx context.Context) (struct{}, error) {
		return struct{}{}, r.Bucket.Put(ctx, checkpoint.Key, checkpoint.Body)
	})
	if err != nil {
		progress.WriteFailed()
		r.Log.Warn("recovery checkpoint failed; continuing without new checkpoints", "session", held.dead, logline.Error(err))
	}
}

var errDisappeared = fmt.Errorf("checkpoint disappeared")

func hinted[R any](ctx context.Context, clock Clock, request func(context.Context) (R, error)) (R, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	fired, stop := clock.NewTimer(heartbeat)
	defer stop()
	ended := make(chan struct{})
	watcher := make(chan bool, 1)
	go func() {
		select {
		case <-fired:
			cancel()
			watcher <- true
		case <-ended:
			watcher <- false
		}
	}()
	value, err := request(ctx)
	close(ended)
	if expired := <-watcher; expired && err != nil {
		err = fmt.Errorf("no answer within %s: %w", heartbeat, err)
	}
	return value, err
}
