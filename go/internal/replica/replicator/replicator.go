package replicator

import (
	"context"
	"log/slog"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/Cell-Objects/mitosis-go/go/internal/policy/parts"
	"github.com/Cell-Objects/mitosis-go/go/internal/replica/client"
	"github.com/Cell-Objects/mitosis-go/go/internal/replica/layout"
	"github.com/Cell-Objects/mitosis-go/go/internal/replica/restore"
	"github.com/Cell-Objects/mitosis-go/go/internal/replica/store"
)

type Deps struct {
	Engine Engine                                                             `required:"takes the saves out of the databases"`
	Store  store.Store                                                        `required:"the bucket the saves go to"`
	Owns   func(ctx context.Context, cell string, epoch uint64) (bool, error) `required:"says whether a cell is still ours before its old packages go"`
	Ledger *Ledger                                                            `required:"carries the confirmed saves of an engine that died over to the next"`
	Clock  Clock                                                              `optional:"the system's clock"`
	Log    *slog.Logger
}

type Replicator struct {
	config Config
	engine Engine
	owns   func(ctx context.Context, cell string, epoch uint64) (bool, error)
	store  store.Store
	ledger *Ledger
	clock  Clock
	log    *slog.Logger

	ctx        context.Context
	cancel     context.CancelCauseFunc
	watch      sync.WaitGroup
	settled    chan struct{}
	settleOnce sync.Once

	tasks      *taskGroup
	closeTasks *taskGroup

	closeGate sync.Mutex
	cellsMu   sync.Mutex
	cells     map[cellKey]*cell
	turning   map[cellKey]int
	stoppedMu sync.Mutex
	stopped   map[cellKey]*stoppedCell

	registration registration
	looks        looks
	dirty        signal
	dirtyShip    signal
	compactions  workQueue
	restoreSlots restore.Slots
	uploads      slots
	facets       facetSlots

	lastProofMs atomic.Uint64
	vfsSerial   atomic.Uint64
}

type stoppedCell struct {
	cell  *cell
	retry bool
}

func New(config Config, deps Deps) *Replicator {
	parts.Must(deps)
	r := &Replicator{
		config:       config,
		engine:       traceEngine(deps.Engine),
		owns:         deps.Owns,
		store:        deps.Store,
		ledger:       deps.Ledger,
		clock:        deps.Clock,
		log:          deps.Log,
		tasks:        newTaskGroup(),
		closeTasks:   newTaskGroup(),
		cells:        map[cellKey]*cell{},
		turning:      map[cellKey]int{},
		stopped:      map[cellKey]*stoppedCell{},
		settled:      make(chan struct{}),
		dirty:        newSignal(),
		dirtyShip:    newSignal(),
		compactions:  workQueue{added: newSignal()},
		looks:        looks{next: map[cellKey]*look{}},
		restoreSlots: restore.NewSlots(config.RestoreSlots),
		uploads:      slots{newSemaphore(config.SyncSlots)},
		facets:       newFacetSlots(),
	}
	if r.clock == nil {
		r.clock = SystemClock()
	}
	if r.log == nil {
		r.log = slog.Default()
	}
	r.ctx, r.cancel = context.WithCancelCause(context.Background())
	r.watch.Go(func() {
		select {
		case <-r.engine.Lost():
			r.Halt(ErrEngineLost)
		case <-r.ctx.Done():
		}
	})
	r.tasks.spawn(r.syncLoop)
	r.tasks.spawn(r.shipLoop)
	if config.Flush > 0 {
		r.tasks.spawn(r.bundleLoop)
	}
	if config.Compaction != nil {
		r.tasks.spawn(func() { r.compactionLoop(&r.compactions) })
		r.tasks.spawn(func() { r.compactionLoop(&r.facets.compactions) })
	}
	return r
}

func (r *Replicator) Ledger() *Ledger { return r.ledger }

func (r *Replicator) isHalted() bool { return r.ctx.Err() != nil }

func (r *Replicator) bind(caller context.Context) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancelCause(r.ctx)
	end := func() { cancel(context.Cause(caller)) }
	if caller.Err() != nil {
		end()
	}
	stop := context.AfterFunc(caller, end)
	return boundContext{ctx, caller}, func() {
		stop()
		cancel(nil)
	}
}

type boundContext struct {
	context.Context
	values context.Context
}

func (c boundContext) Value(key any) any {
	if value := c.Context.Value(key); value != nil {
		return value
	}
	return c.values.Value(key)
}

func (r *Replicator) resident(key cellKey) *cell {
	r.cellsMu.Lock()
	defer r.cellsMu.Unlock()
	return r.cells[key]
}

func (r *Replicator) active(wanted func(*cell) bool) []*cell {
	var cells []*cell
	r.cellsMu.Lock()
	for _, c := range r.cells {
		if wanted(c) {
			cells = append(cells, c)
		}
	}
	r.cellsMu.Unlock()
	slices.SortFunc(cells, func(a, b *cell) int { return compareKeys(a.key, b.key) })
	return cells
}

func everyCell(*cell) bool { return true }

func (c *cell) dirty() bool { return c.reqSeq.Load() > c.syncedSeq.Load() }

func (r *Replicator) Resident(cell string, epoch uint64) bool {
	return r.resident(cellKey{cell, epoch}) != nil
}

func (r *Replicator) Checkpoint(ctx context.Context, cell string, epoch uint64, mode CheckpointMode) (CheckpointResult, error) {
	c := r.resident(cellKey{cell, epoch})
	if c == nil {
		return CheckpointResult{}, errNotResident
	}
	ctx, cancel := r.bind(ctx)
	defer cancel()
	if err := c.lock.acquire(ctx); err != nil {
		return CheckpointResult{}, err
	}
	defer c.lock.release()
	if c.hasEnded() {
		return CheckpointResult{}, errClosed
	}
	return r.engine.Checkpoint(ctx, cell, epoch, mode)
}

func (r *Replicator) clientFor(key cellKey) *client.Object {
	return client.NewObject(r.store, client.ObjectConfig{
		Prefix:       layout.EpochPrefix(r.config.Prefix, key.cell, key.epoch),
		TimestampKey: r.config.TimestampKey,
		Log:          r.log,
	})
}
