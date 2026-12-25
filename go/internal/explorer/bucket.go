package explorer

import (
	"context"
	"fmt"

	"golang.org/x/sync/errgroup"

	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/records"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
	"github.com/Cell-Objects/mitosis-go/go/internal/replica/store"
)

const leasesAtOnce = 16

func (e *Explorer) owner(ctx context.Context, cell string) outcome.Read[records.Owner] {
	key := records.OwnerKey(cell)
	body, found, err := outcome.Get(store.Lookup(ctx, e.bucket, e.prefix+key))
	if err != nil || !found {
		return outcome.FromLookup(records.Owner{}, false, err)
	}
	owner, err := records.DecodeOwner(body)
	if err != nil {
		return outcome.Failed[records.Owner]{Err: fmt.Errorf("decode %s: %w", key, err)}
	}
	return outcome.Found[records.Owner]{Value: owner}
}

func (e *Explorer) leases(ctx context.Context) ([]records.NodeLease, error) {
	var keys []string
	options := store.ListOptions{Prefix: e.prefix + records.NodeLeasePrefix}
	for {
		page, err := e.bucket.List(ctx, options)
		if err != nil {
			return nil, err
		}
		for _, object := range page.Objects {
			if _, ok := records.NodeFromLeaseKey(object.Key[len(e.prefix):]); ok {
				keys = append(keys, object.Key)
			}
		}
		if page.NextToken == "" {
			break
		}
		options.Token = page.NextToken
	}
	leases := make([]records.NodeLease, len(keys))
	all, ctx := errgroup.WithContext(ctx)
	all.SetLimit(leasesAtOnce)
	for i, key := range keys {
		all.Go(func() error {
			body, found, err := outcome.Get(store.Lookup(ctx, e.bucket, key))
			if err != nil || !found {
				return err
			}
			if leases[i], err = records.DecodeNodeLease(body); err != nil {
				return fmt.Errorf("decode %s: %w", key, err)
			}
			return nil
		})
	}
	return leases, all.Wait()
}
