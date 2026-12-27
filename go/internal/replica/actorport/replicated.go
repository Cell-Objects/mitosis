package actorport

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/actor"
	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
	"github.com/Cell-Objects/mitosis-go/go/internal/facets/streams"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/parts"
	"github.com/Cell-Objects/mitosis-go/go/internal/replica/replicator"
	"github.com/Cell-Objects/mitosis-go/go/internal/testhooks"
)

const abandonPoll = 2 * time.Millisecond

type FacetStreams interface {
	Register(cell string, spec core.RestoreSpec)
	Resident(cell string, epoch uint64) []string
	LeaveRoot(ctx context.Context, cell string, epoch uint64, rootResident bool,
		bring func(ctx context.Context, stream string) (streams.Brought, error)) error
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
	Tails  Tails           `required:"says that saves of a room or its facets are unproved for good (rule F1-R)"`
}

type Tails interface {
	Unproved(room string, epoch uint64) bool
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
	err = p.ensureDurable(ctx, r, cell, epoch, revocable)
	if r.GivenUp(cell, epoch) {
		return lostItsProof(cell, epoch)
	}
	return err
}

func (p *Replicated) ensureDurable(ctx context.Context, r Replication, cell string, epoch uint64, revocable bool) error {
	for _, facet := range p.o.Facets.Resident(cell, epoch) {
		err := r.HandoffGate(ctx, facet, epoch, revocable)
		if !r.Resident(facet, epoch) {
			if err := p.ended(r, cell, facet, epoch, err); err != nil {
				return err
			}
			continue
		}
		if err != nil {
			return err
		}
	}
	if err := r.HandoffGate(ctx, cell, epoch, revocable); err != nil {
		return err
	}
	if p.o.Tails.Unproved(cell, epoch) {
		return lostItsProof(cell, epoch)
	}
	return nil
}

func (p *Replicated) ended(r Replication, cell, facet string, epoch uint64, gate error) error {
	switch {
	case !slices.Contains(p.o.Facets.Resident(cell, epoch), facet):
		return nil
	case !r.Resident(cell, epoch):
		return cmp.Or(gate, notResident(cell, epoch))
	}
	return lostItsProof(facet, epoch)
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
		if proves && p.o.Tails.Unproved(cell, epoch) {
			return lostItsProof(cell, epoch)
		}
		return err
	}
	r.Settle(ctx)
	if proves && (p.o.Tails.Unproved(cell, epoch) || r.GivenUp(cell, epoch)) {
		return p.lose(ctx, r, cell, epoch)
	}
	if proves {
		err = p.leave(ctx, r, request)
	} else {
		err = p.o.Facets.StopRoot(ctx, cell, epoch, r.Resident(cell, epoch),
			func(ctx context.Context) error { return stopStream(ctx, r, cell, epoch, mode) },
			func(ctx context.Context, stream string) error {
				if !r.Resident(stream, epoch) {
					return nil
				}
				return stopStream(ctx, r, stream, epoch, mode)
			})
	}
	if err != nil {
		return err
	}
	p.forget(cell, epoch)
	return nil
}

func (p *Replicated) leave(ctx context.Context, r Replication, request actor.CloseRequest) error {
	cell, epoch := request.Cell, request.Epoch
	var facets atomic.Bool
	var mu sync.Mutex
	var streamsBrought []*replicator.Brought
	brought := func(b *replicator.Brought, err error) (streams.Brought, error) {
		if err != nil {
			return nil, err
		}
		mu.Lock()
		defer mu.Unlock()
		streamsBrought = append(streamsBrought, b)
		return b, nil
	}
	bring := func(ctx context.Context, stream string) (streams.Brought, error) {
		preserve := request.PreserveLocal
		if stream != cell {
			if !r.Resident(stream, epoch) {
				if p.o.Tails.Unproved(stream, epoch) {
					return nil, lostItsProof(stream, epoch)
				}
				return nil, streams.ErrGone
			}
			facets.Store(true)
			preserve = false
		}
		switch {
		case request.Mode == actor.StopEvict:
			return brought(bringToEvict(ctx, r, stream, epoch, preserve, request.Abandon))
		case request.FailedStart:
			return brought(r.BringUnstarted(ctx, stream, epoch))
		default:
			return brought(r.BringToRelease(ctx, stream, epoch))
		}
	}
	err := p.o.Facets.LeaveRoot(ctx, cell, epoch, r.Resident(cell, epoch), bring)
	switch {
	case errors.Is(err, actor.ErrStopLostItsProof), r.GivenUp(cell, epoch):
		return p.lose(ctx, r, cell, epoch)
	case err == nil && (facets.Load() && p.o.Tails.Unproved(cell, epoch) || slices.ContainsFunc(streamsBrought, (*replicator.Brought).LeftMore)):
		return p.lose(ctx, r, cell, epoch)
	}
	return err
}

func (p *Replicated) lose(ctx context.Context, r Replication, cell string, epoch uint64) error {
	discard := func(stream string) error { r.Discard(stream, epoch); return nil }
	err := p.o.Facets.StopRoot(ctx, cell, epoch, r.Resident(cell, epoch),
		func(context.Context) error { return discard(cell) },
		func(_ context.Context, stream string) error { return discard(stream) })
	if err != nil {
		return err
	}
	p.forget(cell, epoch)
	return lostItsProof(cell, epoch)
}

func (p *Replicated) forget(cell string, epoch uint64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if at, ok := p.active[cell]; ok && at.epoch == epoch {
		delete(p.active, cell)
	}
}

func (p *Replicated) LostItsProof(cell string, epoch uint64) bool {
	r, _, err := p.o.Slot.get()
	if err == nil {
		ctx, cancel := context.WithTimeout(context.Background(), settleWait)
		r.Settle(ctx)
		cancel()
	}
	if !p.o.Tails.Unproved(cell, epoch) {
		return false
	}
	return err != nil || !r.Resident(cell, epoch) &&
		!slices.ContainsFunc(p.o.Facets.Resident(cell, epoch), func(facet string) bool { return r.Resident(facet, epoch) })
}

const settleWait = 5 * time.Second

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

func stopStream(ctx context.Context, r Replication, stream string, epoch uint64, mode actor.StopMode) error {
	switch mode {
	case actor.StopCloseInPlace:
		return r.CloseInPlace(ctx, stream, epoch)
	case actor.StopDiscard:
		r.Discard(stream, epoch)
		return nil
	case actor.StopEvict, actor.StopRebase:
		return fmt.Errorf("the stop mode %s needs a proof", mode)
	}
	return fmt.Errorf("unknown stop mode %d", mode)
}

func bringToEvict(ctx context.Context, r Replication, stream string, epoch uint64, preserve bool, signal *actor.EvictionAbandon) (*replicator.Brought, error) {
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
	b, err := r.BringToEvict(ctx, stream, epoch, preserve, abandon)
	if errors.Is(err, replicator.ErrAbandoned) {
		return nil, fmt.Errorf("%w: %w", actor.ErrEvictionAbandoned, err)
	}
	return b, err
}
