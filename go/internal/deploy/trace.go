package deploy

import (
	"context"
	"log/slog"
	"os"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/bucket"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
	"github.com/Cell-Objects/mitosis-go/go/internal/trace"
)

func removeTemporary(ctx context.Context, directory string) {
	if err := os.RemoveAll(directory); err != nil && trace.CLI.On() {
		trace.CLI.Event(ctx, "deploy.scratch_left", slog.String("path", directory), trace.Err(err))
	}
}

type tracedBucket struct{ Bucket }

func traced(bucket Bucket) Bucket {
	if !trace.CLI.On() {
		return bucket
	}
	return tracedBucket{bucket}
}

func (b tracedBucket) op(ctx context.Context, ev, key string, began time.Time, err error, attrs ...slog.Attr) {
	trace.CLI.Event(ctx, ev, append([]slog.Attr{slog.String("key", key), trace.Dur(time.Since(began)), trace.Err(err)}, attrs...)...)
}

func (b tracedBucket) Get(ctx context.Context, key string) outcome.Read[[]byte] {
	began := time.Now()
	result := b.Bucket.Get(ctx, key)
	body, token, found, err := outcome.GetVersion(result)
	b.op(ctx, "deploy.bucket.get", key, began, err, slog.Bool("found", found), slog.Int("bytes", len(body)), slog.String("cas", token))
	return result
}

func (b tracedBucket) Head(ctx context.Context, key string) outcome.Read[string] {
	began := time.Now()
	result := b.Bucket.Head(ctx, key)
	token, found, err := outcome.Get(result)
	b.op(ctx, "deploy.bucket.head", key, began, err, slog.Bool("found", found), slog.String("cas", token))
	return result
}

func (b tracedBucket) HeadWithMeta(ctx context.Context, key, name string) outcome.Read[bucket.ObjectMetadata] {
	began := time.Now()
	result := b.Bucket.HeadWithMeta(ctx, key, name)
	meta, found, err := outcome.Get(result)
	b.op(ctx, "deploy.bucket.head_meta", key, began, err, trace.Outcome(outcome.Name(result)), slog.Bool("found", found), slog.Uint64("size", meta.Size), slog.String("meta", name))
	return result
}

func (b tracedBucket) Put(ctx context.Context, key string, body []byte) error {
	began := time.Now()
	err := b.Bucket.Put(ctx, key, body)
	b.op(ctx, "deploy.bucket.put", key, began, err, slog.Int("bytes", len(body)))
	return err
}

func (b tracedBucket) PutWithMeta(ctx context.Context, key string, body []byte, name, value string) error {
	began := time.Now()
	err := b.Bucket.PutWithMeta(ctx, key, body, name, value)
	b.op(ctx, "deploy.bucket.put_meta", key, began, err, slog.Int("bytes", len(body)), slog.String("meta", name))
	return err
}

func (b tracedBucket) PutCAS(ctx context.Context, key string, body []byte, token *string) outcome.Write {
	began := time.Now()
	result := b.Bucket.PutCAS(ctx, key, body, token)
	ifCAS := ""
	if token != nil {
		ifCAS = *token
	}
	b.op(ctx, "deploy.bucket.put_cas", key, began, outcome.WriteErr(result), slog.Int("bytes", len(body)), slog.String("if_cas", ifCAS), slog.Bool("create", token == nil), trace.Outcome(outcome.WriteName(result)))
	return result
}

func traceFile[T any](path string, read outcome.Read[T]) {
	if trace.CLI.On() {
		trace.CLI.Event(context.Background(), "deploy.file", trace.Answer(read, slog.String("path", path))...)
	}
}
