package actorport

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/actor"
	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/parts"
	"github.com/Cell-Objects/mitosis-go/go/internal/replica/replicator"
	"github.com/Cell-Objects/mitosis-go/go/internal/testhooks"
)

const abandonPoll = 2 * time.Millisecond

type FacetStreams interface {
	Register(cell string, spec core.RestoreSpec)
	Resident(cell string, epoch uint64) []string
	StopRoot(ctx context.Context, cell string, epoch uint64, rootResident bool,
		stopRoot func(context.Context) error, stopFacet func(ctx context.Context, stream string) error) error
}

type PersistedAlarms interface {
	PersistedAlarm(cell string, epoch uint64) option.Opt[int64]
}

type Options struct {
	Slot   *Slot           `required:"the replicator of the engine that runs now"`
	Facets FacetStreams    `required:"the streams of a cell's facets"`
	Alarms PersistedAlarms `required:"reports the alarm a restored cell holds"`
	Tails  Tails           `required:"says that a dead engine left confirmed saves outside the bucket (rule F1-R)"`
}

type Tails interface {
	HasTail(stream string, epoch uint64) bool
}

type Replicated struct {
	o Options

	mu     sync.Mutex
	active map[string]activation
}

type activation struct {
	epoch  uint64
	serial uint64
	replicator.Activation
}

var _ actor.Replica = (*Replicated)(nil)

func NewReplicated(o Options) *Replicated {
	parts.Must(o)
	return &Replicated{o: o, active: map[string]activation{}}
}

func (p *Replicated) LocalCells(context.Context) ([]core.LocalCell, error) {
	r, _, err := p.o.Slot.get()
	if err != nil {
		return nil, err
	}
	return r.LocalCells()
}

func (p *Replicated) Restore(ctx context.Context, cell string, spec core.RestoreSpec) (core.RestoreOutcome, error) {
	r, serial, err := p.o.Slot.get()
	if err != nil {
		return core.RestoreOutcome{}, err
	}
	p.o.Facets.Register(cell, spec)
	restored, err := r.Restore(ctx, cell, spec, true)
	if err != nil {
		return core.RestoreOutcome{}, err
	}
	p.mu.Lock()
	p.active[cell] = activation{spec.Epoch, serial, restored}
	p.mu.Unlock()
	return core.RestoreOutcome{Restored: restored.Restored, Alarm: p.restoredAlarm(cell, spec.Epoch)}, nil
}

func (p *Replicated) restoredAlarm(cell string, epoch uint64) option.Opt[core.RestoredAlarm] {
	none := option.None[core.RestoredAlarm]()
	at, ok := p.o.Alarms.PersistedAlarm(cell, epoch).Get()
	if !ok || at < 0 {
		return none
	}
	return option.Some(core.RestoredAlarm{AtMs: at})
}

func (p *Replicated) Storage(cell string, epoch uint64) (Storage, error) {
	_, serial, err := p.o.Slot.get()
	if err != nil {
		return Storage{}, err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	at, ok := p.active[cell]
	if !ok || at.epoch != epoch || at.serial != serial {
		return Storage{}, notResident(cell, epoch)
	}
	return Storage{Path: at.Path, VFS: at.VFS}, nil
}

func (p *Replicated) EnsureDurable(ctx context.Context, cell string, epoch uint64, revocable bool) error {
	r, _, err := p.o.Slot.get()
	if err != nil {
		return err
	}
	for _, facet := range p.o.Facets.Resident(cell, epoch) {
		if err := r.HandoffGate(ctx, facet, epoch, revocable); err != nil {
			return err
		}
	}
	return r.HandoffGate(ctx, cell, epoch, revocable)
}

func (p *Replicated) AwaitDurable(ctx context.Context, cell string, epoch, position uint64) (uint64, core.ProofSource, error) {
	r, _, err := p.o.Slot.get()
	if err != nil {
		return 0, 0, err
	}
	return r.AwaitDurable(ctx, cell, epoch, position)
}

func (p *Replicated) Close(ctx context.Context, request actor.CloseRequest) error {
	cell, epoch, mode := request.Cell, request.Epoch, request.Mode
	testhooks.Pause("stop.closing", cell, func() string { return fmt.Sprintf("epoch=%d mode=%s", epoch, mode) })
	proves := mode == actor.StopEvict || mode == actor.StopRebase
	r, _, err := p.o.Slot.get()
	if err != nil {
		if proves && p.hasTail(cell, epoch) {
			return lostItsProof(cell, epoch)
		}
		return err
	}
	r.Settle(ctx)
	rootResident := r.Resident(cell, epoch)
	if proves && !rootResident && p.hasTail(cell, epoch) {
		return lostItsProof(cell, epoch)
	}
	stopRoot := func(ctx context.Context) error {
		if mode == actor.StopRebase && request.FailedStart {
			return r.ReleaseUnstarted(ctx, cell, epoch)
		}
		return stopStream(ctx, r, cell, epoch, mode, request.PreserveLocal, request.Abandon)
	}
	stopFacet := func(ctx context.Context, stream string) error {
		if !r.Resident(stream, epoch) {
			if proves && p.hasTail(stream, epoch) {
				return lostItsProof(stream, epoch)
			}
			return nil
		}
		return stopStream(ctx, r, stream, epoch, mode, false, nil)
	}
	if err := p.o.Facets.StopRoot(ctx, cell, epoch, rootResident, stopRoot, stopFacet); err != nil {
		return err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if at, ok := p.active[cell]; ok && at.epoch == epoch {
		delete(p.active, cell)
	}
	return nil
}

func (p *Replicated) LostItsProof(cell string, epoch uint64) bool {
	r, _, err := p.o.Slot.get()
	if err == nil {
		ctx, cancel := context.WithTimeout(context.Background(), settleWait)
		r.Settle(ctx)
		cancel()
	}
	if !p.hasTail(cell, epoch) {
		return false
	}
	return err != nil || !r.Resident(cell, epoch)
}

const settleWait = 5 * time.Second

func (p *Replicated) hasTail(stream string, epoch uint64) bool {
	return p.o.Tails.HasTail(stream, epoch)
}

type stopLostItsProof struct {
	stream string
	epoch  uint64
}

func lostItsProof(stream string, epoch uint64) error { return stopLostItsProof{stream, epoch} }

func (e stopLostItsProof) Error() string {
	return fmt.Sprintf("%s at epoch %d: %v", e.stream, e.epoch, actor.ErrStopLostItsProof)
}

func (e stopLostItsProof) Is(target error) bool {
	return target == actor.ErrStopLostItsProof || target == replicator.ErrEngineLost
}

func stopStream(ctx context.Context, r Replication, stream string, epoch uint64, mode actor.StopMode, preserve bool, abandon *actor.EvictionAbandon) error {
	switch mode {
	case actor.StopEvict:
		return evict(ctx, r, stream, epoch, preserve, abandon)
	case actor.StopRebase:
		return r.Release(ctx, stream, epoch)
	case actor.StopCloseInPlace:
		return r.CloseInPlace(ctx, stream, epoch)
	case actor.StopDiscard:
		r.Discard(stream, epoch)
		return nil
	}
	return fmt.Errorf("unknown stop mode %d", mode)
}

func evict(ctx context.Context, r Replication, stream string, epoch uint64, preserve bool, signal *actor.EvictionAbandon) error {
	var abandon *replicator.Abandon
	if signal != nil {
		abandon = new(replicator.Abandon)
		if signal.Requested() {
			abandon.Request()
		} else {
			stop, stopped := make(chan struct{}), make(chan struct{})
			go func() {
				defer close(stopped)
				tick := time.NewTicker(abandonPoll)
				defer tick.Stop()
				for {
					select {
					case <-stop:
						return
					case <-tick.C:
						if signal.Requested() {
							abandon.Request()
							return
						}
					}
				}
			}()
			defer func() { close(stop); <-stopped }()
		}
	}
	err := r.Evict(ctx, stream, epoch, preserve, abandon)
	if errors.Is(err, replicator.ErrAbandoned) {
		return fmt.Errorf("%w: %w", actor.ErrEvictionAbandoned, err)
	}
	return err
}
