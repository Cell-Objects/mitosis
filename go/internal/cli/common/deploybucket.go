package common

import (
	"context"

	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/bucket"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
)

type DeployBucket struct{ *bucket.Store }

func (b DeployBucket) Get(ctx context.Context, key string) outcome.Read[[]byte] {
	return b.Store.Lookup(ctx, key)
}

func (b DeployBucket) Head(ctx context.Context, key string) outcome.Read[string] {
	_, token, found, err := outcome.GetVersion(b.Store.LookupHead(ctx, key))
	return outcome.FromVersion(token, token, found, err)
}

func (b DeployBucket) PutWithMeta(ctx context.Context, key string, body []byte, name, value string) error {
	return b.Store.PutWithMeta(ctx, key, body, []bucket.MetadataEntry{{Name: name, Value: value}})
}

func (b DeployBucket) PutCAS(ctx context.Context, key string, body []byte, token *string) outcome.Write {
	condition := bucket.IfAbsent()
	if token != nil {
		condition = bucket.IfToken(*token)
	}
	return b.Store.PutCAS(ctx, key, body, condition)
}
