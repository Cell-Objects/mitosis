package node

import (
	"cmp"
	"log/slog"

	"github.com/Cell-Objects/mitosis-go/go/internal/actor"
	"github.com/Cell-Objects/mitosis-go/go/internal/alarm"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/bucket"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/leases"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/leases/capacity"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/leases/draintoken"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/leases/fleetloop"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/ownership"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/place"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/stopwatch"
)

type fleet struct {
	store      *bucket.Store
	owners     *ownership.Store
	lease      *leases.Store
	live       *leases.LiveLoad
	reader     *capacity.Reader
	watch      *stopwatch.Watch
	tokens     *stopwatch.Watch
	tokenTTLMs uint64
}

func newFleet(to *connections, log *slog.Logger, store, leaseStore *bucket.Store, node, probeKey string, env *actor.SystemEnv, leaseTTLMs uint64, own settings, follower bool, machine string, here *place.Dir, stamps *place.Stamps) *fleet {
	live := connect(to, &leases.LiveLoad{})
	live.PlacementWeight.Store(own.placementWeight)
	sampleMs := fleetloop.SampleIntervalMs(own.rebalanceMs)
	watch := stopwatch.New(leaseTTLMs)
	tokens, tokenTTLMs := tokenWatch(own)
	return &fleet{
		store:      store,
		live:       live,
		watch:      watch,
		tokens:     tokens,
		tokenTTLMs: tokenTTLMs,
		owners:     ownership.New(connect(to, ownership.Options{Bucket: store, Node: node, MonoMs: env.MonoMs, Logger: log})),
		lease: leases.New(connect(to, leases.Options{
			Bucket: store, SelfBucket: leaseStore, Node: node, ProbePublicKey: probeKey, Load: live, Clock: env, Logger: log,
			TTLMs: leaseTTLMs, Follower: follower, Watch: watch, Machine: machine, Place: here.Place(), Superseded: here.Superseded,
			Start: here.Start(), Stamps: stamps,
		})),
		reader: capacity.New(sampleOptions(to, store, env, leaseTTLMs, sampleMs, log, stamps, watch)),
	}
}

func sampleOptions(to *connections, store *bucket.Store, env *actor.SystemEnv, leaseTTLMs, sampleMs uint64, log *slog.Logger,
	stamps *place.Stamps, leases *stopwatch.Watch) capacity.Options {
	return connect(to, capacity.Options{Bucket: store, WallMs: env.WallMs, LeaseTTLMs: leaseTTLMs, SampleMs: sampleMs, Logger: log,
		Stamps: stamps, Watches: stopwatch.New, Leases: leases})
}

func tokenWatch(own settings) (*stopwatch.Watch, uint64) {
	ttlMs := cmp.Or(own.drainTokenTTLMs, draintoken.TTLMs)
	return stopwatch.New(ttlMs), ttlMs
}

func (c *cells) tokenOptions(to *connections, log *slog.Logger) draintoken.Options {
	return connect(to, draintoken.Options{Bucket: c.fleet.store, Node: c.node, WallMs: c.env.WallMs, Logger: log,
		TTLMs: c.fleet.tokenTTLMs, Stamps: c.stamps, Watch: c.fleet.tokens, Stopwatch: alarm.StopwatchMs})
}

func (f *fleet) close() { f.lease.Close() }
