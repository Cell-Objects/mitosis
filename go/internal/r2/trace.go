package r2

import (
	"context"
	"log/slog"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/trace"
)

func traceProof(ctx context.Context, r *remote, outcome string, began time.Time, wait time.Duration, err error) {
	if !trace.Egress.On() {
		return
	}
	trace.Egress.Event(ctx, "r2.remote.prove", trace.Outcome(outcome), slog.String("binding", r.config.Binding),
		slog.String("bucket", r.config.Bucket), slog.Bool("opened", r.opened), slog.Int("failures", r.failures),
		slog.Int64("retry_in_ms", wait.Milliseconds()), trace.Dur(time.Since(began)), trace.Err(err))
}

func traceOpened(generation uint64, config RemoteConfig, name, how string, err error) {
	if !trace.Egress.On() {
		return
	}
	trace.Egress.Event(context.Background(), "r2.open", trace.Outcome(how), slog.Uint64("generation", generation),
		slog.String("binding", config.Binding), slog.String("bucket", config.Bucket), slog.String("name", name), trace.Err(err))
}

func traceDropped(from uint64, dropped []string, closed, kept int) {
	if !trace.Egress.On() {
		return
	}
	trace.Egress.Event(context.Background(), "r2.opened.drop", slog.Uint64("from", from), slog.Any("names", dropped),
		slog.Int("closed", closed), slog.Int("kept", kept))
}
