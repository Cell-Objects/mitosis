package main

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/Cell-Objects/mitosis-go/go/internal/alarm"
	"github.com/Cell-Objects/mitosis-go/go/internal/alarm/fleetclock"
	"github.com/Cell-Objects/mitosis-go/go/internal/cli/common"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/bucket"
	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
	policyline "github.com/Cell-Objects/mitosis-go/go/internal/policy/line"
	"github.com/Cell-Objects/mitosis-go/go/internal/replica/bucketstore"
)

const leaseApp = "cellobjects-lease"

var fleetTarget = logline.Target("cellobjects::fleet")

const probeAttempts = 3

const replicaApp = "cellobjects-replica"

func replicaOptions(storage common.Storage, lines policyline.Bucket) bucket.OpenOptions {
	timeouts := bucketstore.Timeouts()
	timeouts.Probes = lines.LineProbes()
	return bucket.OpenOptions{
		URL: storage.Bucket, Endpoint: storage.Endpoint.Value, Region: storage.Region, App: replicaApp,
		Timeouts: timeouts,
	}
}

func openStore(ctx context.Context, env *common.Env, settings common.Settings, lines policyline.Bucket) (store, lease, replica *bucket.Store, err error) {
	if settings.DevStore != "" {
		store, err = bucket.OpenDev(settings.DevStore)
		return store, store, store, err
	}
	storage, err := settings.Storage.Resolve(env, "cellobjects-node")
	if err != nil {
		return nil, nil, nil, err
	}
	storage.Timeouts = bucket.TimeoutsOf(lines)
	if store, err = env.OpenBucket(ctx, storage); err != nil {
		return nil, nil, nil, err
	}
	lease, err = bucket.Open(ctx, bucket.OpenOptions{
		URL: storage.Bucket, Endpoint: storage.Endpoint.Value, Region: storage.Region, App: leaseApp, Timeouts: storage.Timeouts,
	})
	if err != nil {
		_ = store.Close()
		return nil, nil, nil, err
	}
	if replica, err = bucket.Open(ctx, replicaOptions(storage, lines)); err != nil {
		_ = lease.Close()
		_ = store.Close()
		return nil, nil, nil, err
	}
	return store, lease, replica, nil
}

var checkClocks = alarm.CheckClocks

func clockVote(env *common.Env, settings common.Settings) (voters int, machine string, err error) {
	voters, err = fleetclock.ClockVoters(env.Setting("CELLOBJECTS_CLOCK_VOTERS"))
	if err != nil {
		return 0, "", err
	}
	if settings.DevStore != "" {
		return 1, "development", nil
	}
	if machine, err = fleetclock.ThisMachine(); err != nil {
		return 0, "", fmt.Errorf("which machine is this? Without that its clock can't vote on the time: %w", err)
	}
	return voters, machine, nil
}

func probeStorage(ctx context.Context, store *bucket.Store, log *slog.Logger) error {
	for attempt := 1; ; attempt++ {
		verdict, err := store.ProbeStartup(ctx)
		switch {
		case err == nil && verdict.Conformant():
			return nil
		case err == nil:
			return fmt.Errorf("the bucket does not keep the storage contract, so cellobjects cannot serve cells "+
				"safely on it: %s. Use a store that supports the required operations", verdict.Violation)
		case ctx.Err() != nil:
			return ctx.Err()
		case attempt < probeAttempts:
			log.Warn("could not verify the bucket storage contract; retrying", fleetTarget, "attempt", attempt, "attempts", probeAttempts,
				logline.ErrorString(logline.Chain(err)))
		default:
			log.Warn("could not verify the bucket storage contract; starting anyway", fleetTarget, "attempts", probeAttempts,
				logline.ErrorString(logline.Chain(err)))
			return nil
		}
	}
}
