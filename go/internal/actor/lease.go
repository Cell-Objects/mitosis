package actor

import (
	"context"
	"errors"
	"log/slog"
	"sync"

	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/arith"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
	"github.com/Cell-Objects/mitosis-go/go/internal/logtier"
	policyoutcome "github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
)

type LeaseAttempts struct {
	Node  string
	Env   Env
	Store LeaseStore
	Log   *slog.Logger
}

func (a *LeaseAttempts) warn(err error, what string) {
	if err != nil {
		a.Log.Warn(what, logline.Error(err))
	}
}

func (a *LeaseAttempts) ReadSelf(ctx context.Context, op core.OpId, authority option.Opt[uint64]) core.EventSelfNodeLeaseRead {
	env, lease, node := a.Env, a.Store, a.Node
	started := env.MonoMs()
	bound := leaseBound(authority, env.WallMs())
	type answer = option.Result[option.Opt[core.NodeLeaseRecord], core.Failure]
	result, finished := within(ctx, env, bound, func(ctx context.Context) answer {
		record, err := policyoutcome.Optional(lease.ReadSelf(ctx, node))
		a.warn(err, "self node lease read failed")
		return toResult(record, err, core.FailureDefinite)
	})
	if !finished {
		result = option.Err[option.Opt[core.NodeLeaseRecord]](core.FailureDefinite)
	}
	record, ok := result.Get()
	a.Log.Info("node lease read-back", "event", "node_lease_readback", "node", node,
		"attempt", attemptName(authority), "found", ok && record.IsSome(), "failed", !ok,
		"timed_out", !finished, "elapsed_ms", arith.SatSubU64(env.MonoMs(), started), "bound_ms", bound.Value,
		"prior_authority_headroom_ms", arith.SatSubU64(authority.Value, env.WallMs()))
	monoMs := env.MonoMs()
	return core.EventSelfNodeLeaseRead{Op: op, NowMonoMs: monoMs, NowMs: env.WallMs(), Result: result}
}

func (a *LeaseAttempts) Write(ctx context.Context, op core.OpId, guard core.CasGuard, record core.NodeLeaseRecord, authority option.Opt[uint64]) core.EventNodeLeaseCasCompleted {
	env, lease := a.Env, a.Store
	started := env.MonoMs()
	attempt := attemptName(authority)
	a.Log.Info("node lease attempt started", "event", "node_lease_attempt_started", "node", record.Node, "attempt", attempt,
		"prior_authority_headroom_ms", arith.SatSubU64(authority.Value, env.WallMs()))
	var box stampBox
	result, finished := within(ctx, env, leaseBound(authority, env.WallMs()),
		func(ctx context.Context) option.Result[core.LeaseCasOutcome, core.Failure] {
			outcome, err := lease.Cas(ctx, guard, record, box.stamp)
			a.warn(err, "node lease CAS failed")
			failure := core.FailureAmbiguous
			if errors.Is(err, ErrNotCommitted) {
				failure = core.FailureDefinite
			}
			return toResult(outcome, err, failure)
		})
	stamped := box.close()
	if !finished {
		result = option.Err[core.LeaseCasOutcome](core.FailureAmbiguous)
	}
	outcome, _ := result.Get()
	_, applied := outcome.(core.LeaseCasOutcomeApplied)
	a.Log.Info("node lease attempt completed", "event", "node_lease_attempt", "node", record.Node, "attempt", attempt,
		"applied", applied, "failed", result.IsErr(), "failure", result.Err.String(), "timed_out", !finished,
		"elapsed_ms", arith.SatSubU64(env.MonoMs(), started),
		"prior_authority_headroom_ms", arith.SatSubU64(authority.Value, env.WallMs()),
		"candidate_headroom_ms", arith.SatSubU64(record.ExpiresMs, env.WallMs()))
	return core.EventNodeLeaseCasCompleted{Op: op, NowMonoMs: env.MonoMs(), Result: result, StampedLogState: stamped}
}

type stampBox struct {
	mu     sync.Mutex
	value  option.Opt[logtier.LogState]
	closed bool
}

func (b *stampBox) stamp(value option.Opt[logtier.LogState]) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return ErrAttemptOver
	}
	b.value = value
	return nil
}

func (b *stampBox) close() option.Opt[logtier.LogState] {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.closed = true
	return b.value
}

func leaseBound(authority option.Opt[uint64], wallMs uint64) option.Opt[uint64] {
	expiresMs, ok := authority.Get()
	if !ok {
		return option.None[uint64]()
	}
	return option.Some(min(max(arith.SatSubU64(expiresMs, wallMs)/2, 250), 2_500))
}

func attemptName(authority option.Opt[uint64]) string {
	if authority.IsSome() {
		return "renew"
	}
	return "acquire"
}
