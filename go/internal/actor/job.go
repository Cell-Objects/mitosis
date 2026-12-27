package actor

import (
	"context"

	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
)

type Job struct {
	Name string
	Op   core.OpId
	Cell string
	run  func(ctx context.Context) Completed
}

func (j Job) Run(ctx context.Context) Completed { return j.run(ctx) }

type Completed struct {
	Event          core.Event
	timing         stageTiming
	published      publication
	started        placement
	watched        watchRef
	owed           owedProof
	lost, endedRun *lostRun
}

type placement struct {
	cell   string
	op     core.OpId
	engine string
}

type publication struct {
	cell  string
	op    core.OpId
	epoch uint64
}

func (a *Actor) start(name string, op core.OpId, cell string, run func(ctx context.Context) Completed) {
	a.out.Jobs = append(a.out.Jobs, Job{Name: name, Op: op, Cell: cell, run: run})
}

func (a *Actor) startTimed(name string, op core.OpId, cell string, stage routeStage, run func(ctx context.Context) core.Event) {
	a.routeEffectStarted(cell)
	clock := a.opts.Env
	a.start(name, op, cell, func(ctx context.Context) Completed {
		started := clock.MonoMs()
		event := run(ctx)
		return Completed{Event: event, timing: stageTiming{cell: cell, stage: stage, elapsedUs: elapsedUs(started, clock.MonoMs())}}
	})
}

func within[T any](ctx context.Context, env Env, ms option.Opt[uint64], fn func(context.Context) T) (T, bool) {
	result := new(T)
	task := env.Go(ctx, func(ctx context.Context) { *result = fn(ctx) })
	defer task.Cancel()
	if !task.Wait(ctx, ms) {
		var zero T
		return zero, false
	}
	return *result, true
}

func toResult[T any](value T, err error, failure core.Failure) option.Result[T, core.Failure] {
	if err != nil {
		return option.Err[T](failure)
	}
	return option.Ok[core.Failure](value)
}

func unitResult(err error, failure core.Failure) option.Result[option.Unit, core.Failure] {
	return toResult(option.Unit{}, err, failure)
}
