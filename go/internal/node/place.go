package node

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/bucket"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/place"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/records"
	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
	policyoutcome "github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
)

const (
	defaultPlaceLeaseWaitMs = 60_000
	placeLeasePoll          = time.Second
)

type lessee interface {
	Lookup(ctx context.Context, key string) policyoutcome.Read[[]byte]
	List(ctx context.Context, prefix string) ([]bucket.Meta, error)
}

func settlePlace(ctx context.Context, here *place.Dir, leases lessee, name string, wait time.Duration, log *slog.Logger) error {
	lease, err := placeLease(ctx, leases, name, wait)
	if err != nil {
		return err
	}
	if lease.Place != here.Place() {
		lease.Seen = 0
	}
	lease.Seen = max(lease.Seen, seenStart(ctx, leases, name, here.Place(), log))
	if err := here.Settle(lease); err != nil {
		return err
	}
	for _, gone := range here.Disowned() {
		way := "There were no fragments to set aside."
		if gone.Aside != "" {
			way = fmt.Sprintf("Its fragments are in %s. If that directory is complete and the original disk is gone for good, stop "+
				"this node, rename %s back to peerlog, and put place-id.%s back as place-id and runs.%s as runs: the other nodes "+
				"then find the fragments again.", gone.Aside, gone.Aside, gone.Place, gone.Place)
		}
		log.Error("this data directory is not the place it names, and starts as a new place under the same name: "+gone.Why+
			". To the fleet the old place is silent, and a recovery that needs it gives its writes up after a grace. "+way,
			"event", "place_disowned", "old_place", gone.Place.String(), "place", here.Place().String(), "dir", here.Path())
	}
	if here.Drawn() && len(here.Disowned()) == 0 {
		log.Info("a place id was drawn for this data directory", "event", "place_drawn", "place", here.Place().String(),
			"dir", here.Path())
	}
	return nil
}

func placeLease(ctx context.Context, leases lessee, name string, wait time.Duration) (place.Lease, error) {
	key := records.NodeLeaseKey(name)
	deadline := time.Now().Add(wait)
	for {
		body, found, err := policyoutcome.Get(leases.Lookup(ctx, key))
		switch {
		case err == nil && !found:
			return place.Lease{}, nil
		case err == nil:
			lease, err := records.DecodeNodeLease(body)
			if err != nil {
				return place.Lease{}, fmt.Errorf("the lease %s does not decode, so the data directory cannot be checked "+
					"against it: %w", key, err)
			}
			held := place.Lease{Place: lease.Place, Seen: lease.Start}
			if run, err := place.ParseRun(lease.Generation); err == nil {
				held.Run = run
			}
			return held, nil
		case ctx.Err() != nil:
			return place.Lease{}, stoppedBooting{cause: context.Cause(ctx), waiting: "the lease of this node's name"}
		case time.Now().After(deadline):
			return place.Lease{}, fmt.Errorf("the lease %s cannot be read, so the data directory cannot be checked against "+
				"it: %w", key, err)
		}
		slog.Default().Debug("the lease of this node's name cannot be read yet", "key", key, logline.Error(err))
		timer := time.NewTimer(placeLeasePoll)
		select {
		case <-ctx.Done():
			timer.Stop()
			return place.Lease{}, stoppedBooting{cause: context.Cause(ctx), waiting: "the lease of this node's name"}
		case <-timer.C:
		}
	}
}

func seenStart(ctx context.Context, leases lessee, name string, here place.ID, log *slog.Logger) uint64 {
	objects, err := leases.List(ctx, records.NodeLeasePrefix)
	if err != nil {
		log.Warn("the fleet's leases cannot be listed, so the data directory is checked against its own lease only",
			"event", "place_leases_unlisted", logline.Error(err))
		return 0
	}
	var seen uint64
	for _, object := range objects {
		body, found, err := policyoutcome.Get(leases.Lookup(ctx, object.Key))
		if err != nil || !found {
			continue
		}
		lease, err := records.DecodeNodeLease(body)
		if err != nil || lease.Log == nil {
			continue
		}
		if member, named := lease.Log.Places[name]; named && member.ID == here {
			seen = max(seen, member.Start)
		}
	}
	return seen
}

func beginRun(here *place.Dir, generation string) (place.Run, error) {
	run, err := place.ParseRun(generation)
	if err != nil {
		return place.Run{}, fmt.Errorf("this start's generation %q is no run: %w", generation, err)
	}
	return run, here.Begin(run)
}
