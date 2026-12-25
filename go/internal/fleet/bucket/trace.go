package bucket

import (
	"context"
	"io"
	"log/slog"
	"strconv"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
	"github.com/Cell-Objects/mitosis-go/go/internal/trace"
)

func traced(b Bucket) Bucket {
	if !trace.Bucket.On() {
		return b
	}
	if _, already := b.(tracedBucket); already {
		return b
	}
	return tracedBucket{b}
}

type tracedBucket struct{ Bucket }

var putModes = [...]string{"overwrite", "create", "update"}

func modeName(m PutMode) string {
	if int(m) >= 0 && int(m) < len(putModes) {
		return putModes[m]
	}
	return "mode(" + strconv.Itoa(int(m)) + ")"
}

func verdict(err error, conditional bool) string {
	switch {
	case conditional:
		return outcome.WriteName(ClassifyCAS("", err))
	case err == nil:
		return "ok"
	case IsNotFound(err):
		return "not_found"
	}
	return "error:" + KindOf(err).String()
}

func (t tracedBucket) op(ctx context.Context, name, key string, began time.Time, err error, conditional bool, attrs ...slog.Attr) {
	all := append([]slog.Attr{slog.String("bucket", t.Bucket.Name()), slog.String("key", key),
		trace.Outcome(verdict(err, conditional)), trace.Dur(time.Since(began)), trace.Err(err)}, attrs...)
	trace.Bucket.Event(ctx, "bucket."+name, all...)
}

func (t tracedBucket) Head(ctx context.Context, key string) (Meta, error) {
	began := time.Now()
	meta, err := t.Bucket.Head(ctx, key)
	t.op(ctx, "head", key, began, err, false, slog.Uint64("size", meta.Size), slog.String("cas", meta.Token))
	return meta, err
}

func (t tracedBucket) Get(ctx context.Context, key string, opts GetOptions) (*Object, error) {
	began := time.Now()
	object, err := t.Bucket.Get(ctx, key, opts)
	attrs := []slog.Attr{slog.String("if_match", opts.IfMatch),
		slog.String("if_none_match", opts.IfNoneMatch), slog.String("if_cas", opts.IfToken), slog.Bool("streaming", opts.Streaming)}
	if opts.Range != (Range{}) {
		attrs = append(attrs, slog.Any("range", opts.Range))
	}
	if object != nil {
		attrs = append(attrs, slog.Uint64("size", object.Meta.Size), slog.Uint64("offset", object.Offset),
			slog.Uint64("length", object.Length), slog.String("cas", object.Meta.Token))
	}
	t.op(ctx, "get", key, began, err, false, attrs...)
	return object, err
}

func (t tracedBucket) Put(ctx context.Context, key string, body []byte, opts PutOptions) (PutResult, error) {
	began := time.Now()
	result, err := t.Bucket.Put(ctx, key, body, opts)
	conditional := opts.Mode != Overwrite
	shown := any(body)
	if trace.IsSecretName(key) {
		shown = trace.Redacted
	}
	attrs := []slog.Attr{slog.String("mode", modeName(opts.Mode)), slog.Int("bytes", len(body)), trace.In(shown)}
	if opts.Mode == Update {
		attrs = append(attrs, slog.String("if_cas", opts.Token))
	}
	attrs = append(attrs, slog.String("cas", result.Token))
	if !opts.Attributes.isZero() {
		attrs = append(attrs, slog.Any("attributes", opts.Attributes))
	}
	t.op(ctx, "put", key, began, err, conditional, attrs...)
	return result, err
}

func (t tracedBucket) BeginMultipart(ctx context.Context, key string, attributes Attributes) (Multipart, error) {
	began := time.Now()
	m, err := t.Bucket.BeginMultipart(ctx, key, attributes)
	t.op(ctx, "multipart.begin", key, began, err, false, slog.Any("attributes", attributes))
	if err != nil {
		return m, err
	}
	return &tracedMultipart{Multipart: m, bucket: t, key: key}, nil
}

func (t tracedBucket) Delete(ctx context.Context, key string) error {
	began := time.Now()
	err := t.Bucket.Delete(ctx, key)
	t.op(ctx, "delete", key, began, err, false)
	return err
}

func (t tracedBucket) DeleteMany(ctx context.Context, keys []string) ([]string, error) {
	began := time.Now()
	gone, err := t.Bucket.DeleteMany(ctx, keys)
	t.op(ctx, "delete_many", "", began, err, false, slog.Int("asked", len(keys)), slog.Int("gone", len(gone)), trace.In(keys))
	return gone, err
}

func (t tracedBucket) List(ctx context.Context, opts ListOptions) (ListPage, error) {
	began := time.Now()
	page, err := t.Bucket.List(ctx, opts)
	t.op(ctx, "list", opts.Prefix, began, err, false, slog.String("delimiter", opts.Delimiter), slog.String("start_after", opts.StartAfter),
		slog.Int("limit", opts.Limit), slog.Int("objects", len(page.Objects)), slog.Int("prefixes", len(page.Prefixes)),
		slog.Bool("truncated", page.NextToken != ""))
	return page, err
}

func (t tracedBucket) Copy(ctx context.Context, from, to string, opts CopyOptions) error {
	began := time.Now()
	err := t.Bucket.Copy(ctx, from, to, opts)
	t.op(ctx, "copy", to, began, err, opts.IfNotExists, slog.String("from", from), slog.Bool("if_not_exists", opts.IfNotExists))
	return err
}

type tracedMultipart struct {
	Multipart
	bucket tracedBucket
	key    string
	parts  int
	bytes  int64
}

func (m *tracedMultipart) PutPart(ctx context.Context, data []byte) error {
	began := time.Now()
	err := m.Multipart.PutPart(ctx, data)
	m.parts++
	m.bytes += int64(len(data))
	m.bucket.op(ctx, "multipart.part", m.key, began, err, false, slog.Int("part", m.parts), slog.Int("bytes", len(data)))
	return err
}

func (m *tracedMultipart) Complete(ctx context.Context) (PutResult, error) {
	began := time.Now()
	result, err := m.Multipart.Complete(ctx)
	m.bucket.op(ctx, "multipart.complete", m.key, began, err, false, slog.Int("parts", m.parts), slog.Int64("bytes", m.bytes),
		slog.String("cas", result.Token))
	return result, err
}

func (m *tracedMultipart) Abort(ctx context.Context) error {
	began := time.Now()
	err := m.Multipart.Abort(ctx)
	m.bucket.op(ctx, "multipart.abort", m.key, began, err, false, slog.Int("parts", m.parts))
	return err
}

var _ io.Closer = tracedBucket{}

func (a Attributes) isZero() bool {
	return a.ContentType == "" && a.ContentLanguage == "" && a.ContentDisposition == "" && a.ContentEncoding == "" &&
		a.CacheControl == "" && a.Empty == 0 && len(a.Metadata) == 0
}
