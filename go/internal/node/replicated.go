package node

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"

	"github.com/Cell-Objects/mitosis-go/go/internal/capturehost"
	"github.com/Cell-Objects/mitosis-go/go/internal/capturehost/paged"
	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
	"github.com/Cell-Objects/mitosis-go/go/internal/engine/conn"
	"github.com/Cell-Objects/mitosis-go/go/internal/engine/wire"
	"github.com/Cell-Objects/mitosis-go/go/internal/facets/streams"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/bucket"
	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
	replicaport "github.com/Cell-Objects/mitosis-go/go/internal/replica/actorport"
	"github.com/Cell-Objects/mitosis-go/go/internal/replica/bucketstore"
	"github.com/Cell-Objects/mitosis-go/go/internal/replica/replicator"
	"github.com/Cell-Objects/mitosis-go/go/internal/replica/store"
)

type replicated struct {
	to           *connections
	log          *slog.Logger
	config       replicator.Config
	objects      store.Store
	slot         *replicaport.Slot
	port         *replicaport.Replicated
	facets       *streams.Streams
	attached     chan struct{}
	attachedOnce sync.Once

	mu       sync.Mutex
	capture  *capturehost.Host
	engine   string
	ready    chan struct{}
	failed   <-chan struct{}
	open     map[string]map[uint64]bool
	current  *replicator.Replicator
	owns     func(ctx context.Context, cell string, epoch uint64) (bool, error)
	logs     logRegistration
	ledger   *replicator.Ledger
	turns    streams.Turns
	handOver func(next *replicator.Replicator) replicaport.Replication
}

func newReplicated(to *connections, log *slog.Logger, bucketStore, replicaStore *bucket.Store, root string, getenv func(string) (string, bool)) (
	*replicated, error) {
	return newReplicatedWithLedger(to, log, bucketStore, replicaStore, root, getenv, replicator.NewLedger(), streams.NewTurns())
}

func newReplicatedWithLedger(to *connections, log *slog.Logger, bucketStore, replicaStore *bucket.Store, root string, getenv func(string) (string, bool),
	ledger *replicator.Ledger, turns streams.Turns) (*replicated, error) {
	config, err := replicator.ConfigFrom(root, bucketStore.Prefix(), getenv)
	if err != nil {
		return nil, err
	}
	config.TimestampKey = bucketstore.TimestampKey(replicaStore.Backend())
	objects := testOutage(replicaStore.Bucket(), getenv)
	r := &replicated{to: to, log: log, config: config, objects: bucketstore.New(objects), slot: replicaport.NewSlot(), open: map[string]map[uint64]bool{},
		attached: make(chan struct{}), ledger: ledger, turns: turns,
		handOver: func(next *replicator.Replicator) replicaport.Replication { return next }}
	eachEngine[capturehost.Options](to)
	eachEngine[replicator.Deps](to)
	r.facets = streams.New(connect(to, streams.Options{
		Replication: r.slot, Ledger: ledger, Turns: turns, Path: func(cell string, epoch uint64) string { return replicaport.Path(root, cell, epoch) },
		Log: log,
	}))
	r.port = replicaport.NewReplicated(connect(to, replicaport.Options{Slot: r.slot, Facets: r.facets, Alarms: r, Tails: r.ledger}))
	return r, nil
}

func (r *replicated) attach(ctx context.Context, at placed) {
	var faults paged.Reader
	if r.config.PagedRestore {
		faults = r.objects
	}
	capture := capturehost.New(connect(r.to, capturehost.Options{Link: at.node, Objects: faults, Hydrated: r.slot.Hydrated, Log: r.log}))
	deps := connect(r.to, replicator.Deps{
		Engine: &captures{Host: capture, owner: r, engine: at.id}, Store: r.objects, Owns: r.asksOwner, Ledger: r.ledger, Log: r.log,
	})
	r.mu.Lock()
	old := r.capture
	r.capture, r.engine = capture, at.id
	r.ready, r.failed = make(chan struct{}), at.node.Failed()
	clear(r.open)
	r.mu.Unlock()
	err := r.slot.Replace(ctx, func(*replicator.Ledger) replicaport.Replication {
		if old != nil {
			old.Stop()
		}
		next := replicator.New(r.config, deps)
		r.installed(next)
		r.logs.install(next)
		return r.handOver(next)
	})
	r.attachedOnce.Do(func() { close(r.attached) })
	if err != nil {
		r.log.Info("the replicator of the engine before did not close cleanly", "event", "replicator_replaced", "engine", at.id, logline.Error(err))
	}
}

func (r *replicated) serving(engine string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.engine != engine {
		return
	}
	select {
	case <-r.ready:
	default:
		close(r.ready)
	}
}

func (r *replicated) awaitServing(ctx context.Context) error {
	r.mu.Lock()
	engine, ready, failed := r.engine, r.ready, r.failed
	r.mu.Unlock()
	if ready == nil {
		return replicaport.ErrNoEngine
	}
	select {
	case <-ready:
		return nil
	default:
	}
	select {
	case <-ready:
		return nil
	case <-failed:
		return fmt.Errorf("engine %s ended before it took cells: %w", engine, replicaport.ErrNoEngine)
	case <-ctx.Done():
		return context.Cause(ctx)
	}
}

func (r *replicated) handle(ctx context.Context, engine string, message *wire.FromEngine) bool {
	capture := r.capturing(engine)
	return capture != nil && capture.Handle(ctx, message)
}

func (r *replicated) serve(ctx context.Context, engine string, request *conn.Request[*wire.FromEngine]) (work func()) {
	if capture := r.capturing(engine); capture != nil {
		return capture.Serve(ctx, request)
	}
	return nil
}

func (r *replicated) capturing(engine string) *capturehost.Host {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.engine != engine {
		return nil
	}
	return r.capture
}

func (r *replicated) allowed(cell string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.open[cell]) > 0
}

func (r *replicated) captureOpen(engine, cell string, epoch uint64, open bool) (changed bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.engine != engine || r.open[cell][epoch] == open {
		return false
	}
	if !open {
		delete(r.open[cell], epoch)
		if len(r.open[cell]) == 0 {
			delete(r.open, cell)
		}
		return true
	}
	if r.open[cell] == nil {
		r.open[cell] = map[uint64]bool{}
	}
	r.open[cell][epoch] = true
	return true
}

func (r *replicated) PersistedAlarm(cell string, epoch uint64) option.Opt[int64] {
	r.mu.Lock()
	capture := r.capture
	r.mu.Unlock()
	if capture == nil {
		return option.None[int64]()
	}
	alarm, found := capture.PersistedAlarm(cell, epoch)
	if !found || alarm.AtMs == nil {
		return option.None[int64]()
	}
	return option.Some(alarm.GetAtMs())
}

func (r *replicated) close(ctx context.Context) {
	if err := r.slot.Close(ctx); err != nil {
		r.log.Warn("the replicator did not close cleanly", "event", "replicator_close_failed", logline.Error(err))
	}
	r.mu.Lock()
	capture := r.capture
	r.capture = nil
	r.mu.Unlock()
	if capture != nil {
		capture.Stop()
	}
}

type captures struct {
	*capturehost.Host
	owner  *replicated
	engine string
}

func (c *captures) OpenCapture(ctx context.Context, open replicator.OpenCapture) (replicator.Opened, error) {
	added := c.owner.captureOpen(c.engine, open.Cell, open.Epoch, true)
	opened, err := c.Host.OpenCapture(ctx, open)
	if added && err != nil && !errors.Is(err, replicator.ErrUnanswered) {
		c.owner.captureOpen(c.engine, open.Cell, open.Epoch, false)
	}
	return opened, err
}

func (c *captures) Close(ctx context.Context, cell string, epoch uint64) (replicator.Closed, error) {
	closed, err := c.Host.Close(ctx, cell, epoch)
	if err == nil {
		c.owner.captureOpen(c.engine, cell, epoch, false)
	}
	return closed, err
}

type replicaPort struct {
	*replicaport.Replicated
	attached <-chan struct{}
	engines  *replicated
}

func (p replicaPort) Restore(ctx context.Context, cell string, spec core.RestoreSpec) (core.RestoreOutcome, error) {
	if err := p.engines.awaitServing(ctx); err != nil {
		return core.RestoreOutcome{}, err
	}
	return p.Replicated.Restore(ctx, cell, spec)
}

func (p replicaPort) LocalCells(ctx context.Context) ([]core.LocalCell, error) {
	select {
	case <-p.attached:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	return p.Replicated.LocalCells(ctx)
}
