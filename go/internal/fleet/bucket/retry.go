package bucket

import (
	"context"
	"time"
)

func retryIdempotent(ctx context.Context, t Timeouts, run func() error) error {
	start := time.Now()
	for attempt := 0; ; attempt++ {
		err := run()
		if err == nil || attempt >= t.ReadRetries || ctx.Err() != nil ||
			time.Since(start) >= t.RetryCeiling || !retryable(err) {
			return err
		}
		if sleepContext(ctx, retryDelay(attempt)) != nil {
			return err
		}
	}
}

func retryable(err error) bool {
	if KindOf(err) != KindOther {
		return false
	}
	status := StatusOf(err)
	return status == 0 || status >= 500 || status == 429 || status == 408
}
