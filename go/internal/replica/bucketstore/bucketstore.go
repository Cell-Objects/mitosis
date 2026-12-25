package bucketstore

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/bucket"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
	"github.com/Cell-Objects/mitosis-go/go/internal/replica/client"
	"github.com/Cell-Objects/mitosis-go/go/internal/replica/ltxerr"
	"github.com/Cell-Objects/mitosis-go/go/internal/replica/store"
)

const (
	retries      = 3
	retryCeiling = 30 * time.Second
)

func Timeouts() bucket.Timeouts {
	t := bucket.DefaultTimeouts()
	t.Connect = 5 * time.Second
	t.Request = 30 * time.Second
	t.ReadRetries = retries
	t.RetryCeiling = retryCeiling
	return t
}

func TimestampKey(backend bucket.Backend) string {
	if backend == bucket.BackendAzure {
		return client.TimestampKeyUnderscore
	}
	return client.TimestampKey
}

type adapter struct{ b bucket.Bucket }

func New(b bucket.Bucket) store.Store { return adapter{b} }

func translate(err error) error {
	switch {
	case err == nil:
		return nil
	case bucket.IsNotFound(err):
		return fmt.Errorf("%w: %w", fs.ErrNotExist, err)
	case bucket.IsUnauthorized(err):
		return fmt.Errorf("%w: %w", ltxerr.ErrForbidden, err)
	}
	return err
}

func (a adapter) Get(ctx context.Context, key string) ([]byte, string, error) {
	return a.read(ctx, key, bucket.Whole())
}

func (a adapter) GetRange(ctx context.Context, key string, offset, length uint64) ([]byte, error) {
	body, _, err := a.read(ctx, key, bucket.Bounded(offset, length))
	return body, err
}

func (a adapter) read(ctx context.Context, key string, r bucket.Range) ([]byte, string, error) {
	ctx, cancel := context.WithTimeout(ctx, retryCeiling)
	defer cancel()
	for attempt := 0; ; attempt++ {
		object, err := a.b.Get(ctx, key, bucket.GetOptions{Range: r})
		if err != nil {
			return nil, "", translate(err)
		}
		body, err := io.ReadAll(object.Body)
		_ = object.Body.Close()
		if err == nil && uint64(len(body)) != object.Length {
			err = fmt.Errorf("the body has %d bytes, and the store announced %d", len(body), object.Length)
		}
		if err == nil {
			return body, object.Meta.Token, nil
		}
		if attempt == retries || ctx.Err() != nil {
			return nil, "", fmt.Errorf("read %s: %w", key, err)
		}
	}
}

func attributes(metadata store.Metadata) (a bucket.Attributes) {
	for name, value := range metadata {
		a.Metadata = append(a.Metadata, bucket.MetadataEntry{Name: name, Value: value})
	}
	return a
}

func (a adapter) Put(ctx context.Context, key string, body []byte, metadata store.Metadata, condition store.Condition) (string, error) {
	opts := bucket.PutOptions{Attributes: attributes(metadata)}
	switch {
	case condition.IfAbsent && condition.IfToken != "":
		return "", errors.New("a put cannot require both an absent key and a token")
	case condition.IfAbsent:
		opts.Mode = bucket.Create
	case condition.IfToken != "":
		opts.Mode, opts.Token = bucket.Update, condition.IfToken
	}
	result, err := a.b.Put(ctx, key, body, opts)
	if opts.Mode == bucket.Overwrite && bucket.KindOf(err) == bucket.KindNoToken {
		err = nil
	}
	return result.Token, translate(err)
}

func (a adapter) PutConditional(ctx context.Context, key string, body []byte, metadata store.Metadata, condition store.Condition) outcome.Write {
	if err := condition.ValidateConditional(); err != nil {
		return outcome.NotApplied{Err: err}
	}
	return bucket.ClassifyCAS(a.Put(ctx, key, body, metadata, condition))
}

func (a adapter) BeginMultipart(ctx context.Context, key string, metadata store.Metadata) (store.Multipart, error) {
	upload, err := a.b.BeginMultipart(ctx, key, attributes(metadata))
	if err != nil {
		return nil, translate(err)
	}
	return multipart{upload}, nil
}

type multipart struct{ upload bucket.Multipart }

func (m multipart) PutPart(ctx context.Context, part []byte) error {
	return translate(m.upload.PutPart(ctx, part))
}

func (m multipart) Complete(ctx context.Context) error {
	_, err := m.upload.Complete(ctx)
	if bucket.KindOf(err) == bucket.KindNoToken {
		return nil
	}
	return translate(err)
}

func (m multipart) Abort(ctx context.Context) error { return translate(m.upload.Abort(ctx)) }

func (a adapter) List(ctx context.Context, opts store.ListOptions) (store.Page, error) {
	if opts.Token != "" || a.b.Backend() == bucket.BackendAzure {
		opts.StartAfter = ""
	}
	page, err := a.b.List(ctx, bucket.ListOptions(opts))
	if err != nil {
		return store.Page{}, translate(err)
	}
	if opts.Token != "" && page.NextToken == opts.Token {
		return store.Page{}, fmt.Errorf("list %s: the store answered the same continuation token twice", opts.Prefix)
	}
	out := store.Page{Prefixes: page.Prefixes, NextToken: page.NextToken}
	for _, object := range page.Objects {
		out.Objects = append(out.Objects, store.Object{
			Key:      object.Key,
			Size:     int64(min(object.Size, math.MaxInt64)),
			Modified: time.UnixMilli(object.ModifiedMs),
		})
	}
	return out, nil
}

func (a adapter) Delete(ctx context.Context, keys []string) error {
	_, err := a.b.DeleteMany(ctx, keys)
	return translate(err)
}

var ErrReadOnly = errors.New("this store is read-only")

type readOnly struct{ store.Store }

func ReadOnly(s store.Store) store.Store { return readOnly{s} }

func (readOnly) Put(context.Context, string, []byte, store.Metadata, store.Condition) (string, error) {
	return "", ErrReadOnly
}

func (readOnly) PutConditional(context.Context, string, []byte, store.Metadata, store.Condition) outcome.Write {
	return outcome.NotApplied{Err: ErrReadOnly}
}

func (readOnly) BeginMultipart(context.Context, string, store.Metadata) (store.Multipart, error) {
	return nil, ErrReadOnly
}

func (readOnly) Delete(context.Context, []string) error { return ErrReadOnly }
