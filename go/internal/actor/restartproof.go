package actor

import (
	"context"
	"errors"
	"log/slog"

	"github.com/Cell-Objects/mitosis-go/go/internal/core/arith"
	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
	"github.com/Cell-Objects/mitosis-go/go/internal/trace"
)

type proofWatch struct {
	engine string
	id     uint64
	cancel context.CancelFunc
}

type owedProof struct {
	cell, engine string
	epoch        uint64
}

type watchRef struct {
	cell string
	id   uint64
}

func (a *Actor) watchProof(cell, engine string) (context.Context, watchRef) {
	a.unwatchProof(cell)
	a.proofSeq++
	lost, cancel := context.WithCancel(context.Background())
	if _, gone := a.lostEngines[engine]; gone {
		cancel()
	}
	a.proofWatches[cell] = proofWatch{engine: engine, id: a.proofSeq, cancel: cancel}
	return lost, watchRef{cell: cell, id: a.proofSeq}
}

func (a *Actor) unwatchProof(cell string) {
	if watch, found := a.proofWatches[cell]; found {
		watch.cancel()
		delete(a.proofWatches, cell)
	}
}

func (a *Actor) proofDone(ref watchRef) {
	if watch, found := a.proofWatches[ref.cell]; found && watch.id == ref.id {
		watch.cancel()
		delete(a.proofWatches, ref.cell)
	}
}

func (a *Actor) proofsLost(engine string) {
	for cell, watch := range a.proofWatches {
		if watch.engine == engine {
			watch.cancel()
			delete(a.proofWatches, cell)
		}
	}
}

func (a *Actor) proveCommitted(ctx context.Context, why, cell string, epoch uint64, lost context.Context) (runLost bool) {
	replica, env := a.opts.Replica, a.opts.Env
	limit := arith.SatAddU64(env.MonoMs(), a.opts.OperationDeadlineMs)
	for attempt := 1; lost.Err() == nil; attempt++ {
		err := replica.EnsureDurable(ctx, cell, epoch, false)
		if trace.Actor.On() {
			decide(ctx, "restart_proof", trace.Cell(cell), trace.Epoch(epoch), slog.String("why", why),
				slog.Int("attempt", attempt), slog.Bool("engine_lost", lost.Err() != nil), trace.Err(err), trace.Outcome(outcome(err)))
		}
		if err == nil || lost.Err() != nil {
			return false
		}
		if errors.Is(err, ErrStopLostItsProof) {
			return true
		}
		switch {
		case attempt == 1:
			a.log.Warn("the cell restarts in place only once what it committed is proved; proving again",
				"event", "restart_proof_waiting", "why", why, "cell", cell, "epoch", epoch, logline.Error(err))
		case limit != 0 && env.MonoMs() >= limit:
			limit = 0
			a.log.Error("what the cell committed is still not proved; it does not serve until it is, and keeps proving",
				"event", "restart_proof_not_landing", "why", why, "cell", cell, "epoch", epoch, logline.Error(err))
		}
		if env.Sleep(ctx, releaseRetryMs) != nil {
			return false
		}
	}
	return false
}
