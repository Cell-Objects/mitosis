package actor

import (
	"context"
	"sync/atomic"

	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/arith"
	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
)

type lostRun struct {
	cell  string
	epoch uint64
	op    core.OpId
	over  atomic.Bool
}

func (a *Actor) loseRun(run *lostRun) {
	if !a.waitsFor(run.cell, run.op) {
		return
	}
	a.log.Warn("some confirmed saves of the cell are only in the node log, and this run can never prove them; it ends, and the next one brings them back",
		"event", "run_lost_its_proof", "cell", run.cell, "epoch", run.epoch)
	a.lostRuns[run.cell] = run
	a.start("end_lost_run", run.op, run.cell, func(ctx context.Context) Completed {
		a.endLostRun(ctx, run)
		return Completed{endedRun: run}
	})
	a.loseCells([]string{run.cell})
}

func (a *Actor) waitsFor(cell string, op core.OpId) bool {
	phase, _ := a.state.Phase(cell)
	proves, waits := phase.(core.PhaseEnsuringDurability)
	stops, stopping := phase.(core.PhaseCleaning)
	starts, starting := phase.(core.PhaseStarting)
	return waits && proves.Op == op || stopping && stops.Op == op || starting && starts.Op == op
}

func (a *Actor) endLostRun(ctx context.Context, run *lostRun) {
	engine, replica, env := a.opts.Engine, a.opts.Replica, a.opts.Env
	limit := arith.SatAddU64(env.MonoMs(), a.opts.OperationDeadlineMs)
	for attempt := 1; ; attempt++ {
		_, err := engine.Stop(ctx, run.cell, run.epoch, StopDiscard)
		if err == nil {
			err = replica.Close(ctx, CloseRequest{Cell: run.cell, Epoch: run.epoch, Mode: StopDiscard})
		}
		if err == nil {
			run.over.Store(true)
			return
		}
		switch {
		case attempt == 1:
			a.log.Warn("a run that lost its proof is not cleared away yet; trying again", "cell", run.cell, "epoch", run.epoch, logline.Error(err))
		case limit != 0 && env.MonoMs() >= limit:
			limit = 0
			a.log.Error("a run that lost its proof is still not cleared away; the cell does not come back until it is, and the node keeps trying",
				"event", "lost_run_not_ended", "cell", run.cell, "epoch", run.epoch, logline.Error(err))
		}
		if env.Sleep(ctx, releaseRetryMs) != nil {
			return
		}
	}
}

func (r *lostRun) awaitEnd(ctx context.Context, env Env) {
	for r != nil && !r.over.Load() {
		if env.Sleep(ctx, releaseRetryMs) != nil {
			return
		}
	}
}
