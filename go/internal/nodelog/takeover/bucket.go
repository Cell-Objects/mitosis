package takeover

import (
	"context"

	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/bucket"
	"github.com/Cell-Objects/mitosis-go/go/internal/nodelog/recovery"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
)

type FleetBucket struct {
	Store *bucket.Store
}

func (b FleetBucket) Get(ctx context.Context, key string) outcome.Read[[]byte] {
	return b.Store.Lookup(ctx, key)
}

func (b FleetBucket) Put(ctx context.Context, key string, body []byte) error {
	return b.Store.Put(ctx, key, body)
}

func (b FleetBucket) List(ctx context.Context, prefix string) ([]recovery.Bundle, error) {
	listed, err := b.Store.List(ctx, prefix)
	return objects(listed), err
}

func (b FleetBucket) ListPage(ctx context.Context, prefix, after string, limit int) ([]recovery.Bundle, bool, error) {
	page, err := b.Store.ListBlobs(ctx, prefix, after, limit, "")
	return objects(page.Objects), page.Truncated, err
}

func (b FleetBucket) DeleteMany(ctx context.Context, keys []string) []string {
	return b.Store.DeleteMany(ctx, keys)
}

func objects(listed []bucket.Meta) []recovery.Bundle {
	out := make([]recovery.Bundle, len(listed))
	for at, object := range listed {
		out[at] = recovery.Bundle{Key: object.Key, Size: object.Size}
	}
	return out
}
