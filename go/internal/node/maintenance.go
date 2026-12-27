package node

import (
	"context"
	"errors"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	facetplace "github.com/Cell-Objects/mitosis-go/go/internal/facets/place"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/ownership"
	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
	policyoutcome "github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
	"github.com/Cell-Objects/mitosis-go/go/internal/replica/replicator"
)

const (
	localCachePrunePeriod = 60 * time.Second
)

func (r *replicated) installed(next *replicator.Replicator) {
	r.mu.Lock()
	r.current = next
	r.mu.Unlock()
}

func (r *replicated) replicator() *replicator.Replicator {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.current
}

func (r *replicated) pruneLocalCache(ctx context.Context, maxBytes uint64, period time.Duration) {
	if maxBytes == 0 {
		return
	}
	tick := time.NewTicker(period)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
		current := r.replicator()
		if current == nil {
			continue
		}
		kept, evicted, bytes, err := current.PruneLocalCache(maxBytes)
		switch {
		case err != nil:
			r.log.Warn("local cache inventory failed", logline.Error(err))
		case evicted > 0:
			r.log.Info("pruned least-recently-used eviction snapshots", "event", "local_cache_pruned",
				"kept", kept, "evicted", evicted, "bytes", bytes, "max_bytes", maxBytes)
		}
	}
}

func (r *replicated) asksOwner(ctx context.Context, cell string, epoch uint64) (bool, error) {
	r.mu.Lock()
	owns := r.owns
	r.mu.Unlock()
	if owns == nil {
		return false, errors.New("the owner records cannot be read yet")
	}
	return owns(ctx, facetplace.Room(cell), epoch)
}

func ownsIn(owners *ownership.Store, node string) func(ctx context.Context, cell string, epoch uint64) (bool, error) {
	return func(ctx context.Context, cell string, epoch uint64) (bool, error) {
		record, found, err := policyoutcome.Get(owners.Read(ctx, cell))
		if err != nil || !found {
			return false, err
		}
		holder, named := record.Node.Get()
		return named && holder == core.NodeId(node) && record.Epoch == epoch, nil
	}
}
