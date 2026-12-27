package actor

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync/atomic"

	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/arith"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
	policyline "github.com/Cell-Objects/mitosis-go/go/internal/policy/line"
	policyoutcome "github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
	"github.com/Cell-Objects/mitosis-go/go/internal/services/wake"
	"github.com/Cell-Objects/mitosis-go/go/internal/testhooks"
	"github.com/Cell-Objects/mitosis-go/go/internal/trace"
	"github.com/Cell-Objects/mitosis-go/go/internal/workflows"
)

const (
	handoffAlarmRetryMs       uint64 = 100
	handoffAlarmBackoffMostMs uint64 = 2_000
	releaseRetryMs            uint64 = 50
)

func (a *Actor) execute(effect core.Effect, immediate *[]core.Event) {
	ownership, env := a.opts.Ownership, a.opts.Env
	switch e := effect.(type) {
	case core.EffectScheduleTimer:
		a.out.Timers = append(a.out.Timers, a.timers.arm(e.Timer, e.AtMonoMs))
	case core.EffectReadSelfNodeLease:
		a.readSelfLease(e)
	case core.EffectCasNodeLease:
		a.casLease(e)
	case core.EffectReadLocalCells:
		replica := a.opts.Replica
		a.start("read_local_cells", 0, "", func(ctx context.Context) Completed {
			cells, err := replica.LocalCells(ctx)
			a.warn(err, "local reload scan failed", "")
			if len(cells) > 0 {
				err = nil
			}
			return Completed{Event: core.EventLocalCellsRead{Result: toResult(cells, err, core.FailureDefinite)}}
		})
	case core.EffectReadOwner:
		a.startTimed("read_owner", e.Op, e.Cell, stageOwnershipRead, func(ctx context.Context) core.Event {
			record, err := policyoutcome.Optional(ownership.ReadOwnerForClaim(ctx, e.Cell))
			a.warn(err, "ownership read failed", e.Cell)
			return core.EventOwnerRead{Op: e.Op, NowMs: env.WallMs(), Result: toResult(record, err, core.FailureDefinite)}
		})
	case core.EffectReadNodeLease:
		a.startTimed("read_node_lease", e.Op, e.Cell, stageNodeLeaseLookup, func(ctx context.Context) core.Event {
			record, err := policyoutcome.Optional(ownership.ReadNodeLease(ctx, e.Owner))
			a.warn(err, "node lease read failed", e.Cell)
			return core.EventNodeLeaseRead{Op: e.Op, NowMs: env.WallMs(), Result: toResult(record, err, core.FailureDefinite)}
		})
	case core.EffectRecoverNodeLog:
		recovery := a.opts.LogRecovery
		a.startTimed("recover_node_log", e.Op, e.Cell, stageNodeLeaseLookup, func(ctx context.Context) core.Event {
			err := recovery.EnsureRecovered(ctx, e.Owner)
			a.warn(err, "node-log recovery for takeover failed", e.Cell)
			return core.EventNodeLogRecovered{Op: e.Op, Result: unitResult(err, core.FailureAmbiguous)}
		})
	case core.EffectReadCapacityPeers:
		a.startTimed("read_capacity_peers", e.Op, e.Cell, stageCapacityLookup, func(ctx context.Context) core.Event {
			nowMs, peers, err := ownership.CapacityView(ctx)
			if err != nil {
				a.warn(err, "capacity view read failed", e.Cell)
				nowMs = env.WallMs()
			}
			return core.EventCapacityPeersRead{Op: e.Op, NowMs: nowMs, Result: toResult(peers, err, core.FailureDefinite)}
		})
	case core.EffectCasOwner:
		if timing := a.routes[e.Cell]; timing != nil && timing.fresh.IsNone() {
			timing.fresh = option.Some(!e.Takeover && e.Guard == core.CasGuard(core.CasGuardAbsent{}))
		}
		a.startTimed("cas_owner", e.Op, e.Cell, stageOwnershipAcquire, func(ctx context.Context) core.Event {
			outcome, err := ownership.CasOwner(ctx, e.Cell, e.Guard, e.Epoch)
			a.warn(err, "ownership CAS ambiguous", e.Cell)
			return core.EventOwnerCasCompleted{Op: e.Op, Result: toResult(outcome, err, core.FailureAmbiguous)}
		})
	case core.EffectReconcileWakeEntry:
		a.maintainWake(e.Cell, e.Alarm)
	case core.EffectReleaseOwner:
		a.opts.AlarmLedger.ForgetDeaths(e.Cell)
		a.beginHandoffStep(e.Op, e.Cell, handoffRelease)
		a.start("release_owner", e.Op, e.Cell, func(ctx context.Context) Completed {
			outcome, err := ownership.ReleaseOwner(ctx, e.Cell, e.Epoch)
			a.warn(err, "ownership release failed", e.Cell)
			return Completed{Event: core.EventOwnerReleased{Op: e.Op, Result: toResult(outcome, err, core.FailureDefinite)}}
		})
	case core.EffectAdoptReleased:
		a.beginHandoffStep(e.Op, e.Cell, handoffAdopt)
		a.startAdoption(e)
	case core.EffectCancelCellActivity:
		a.cancelCellActivity(e, immediate)
	case core.EffectStopComes:
		a.opts.Engine.StopComes(e.Cell)
	case core.EffectRestore:
		a.restore(e)
	case core.EffectStartRuntime:
		a.startRuntime(e)
	case core.EffectPublish:
		a.publish(e, immediate)
	case core.EffectEvictionAdmission:
		admission, ok := e.Result.Get()
		switch {
		case !ok:
			a.finishEviction(e.Request, option.Err[core.EvictSuccess](e.Result.Err))
		case admission == core.EvictionAdmissionAbsent:
			a.finishEviction(e.Request, option.Ok[core.EvictError](core.EvictSuccessAlreadyAbsent))
		}
	case core.EffectEvictionFinished:
		a.finishEviction(e.Request, e.Result)
	case core.EffectEnsureDurable:
		if timing := a.handoffs[e.Cell]; timing != nil && timing.quiesceUs == 0 {
			timing.quiesceUs = elapsedUs(timing.nominatedMonoMs, a.monoMs())
		}
		a.beginHandoffStep(e.Op, e.Cell, handoffDurability)
		replica := a.opts.Replica
		a.start("ensure_durable", e.Op, e.Cell, func(ctx context.Context) Completed {
			testhooks.Pause("evict.ensuring", e.Cell, func() string { return fmt.Sprintf("epoch=%d", e.Epoch) })
			err := replica.EnsureDurable(ctx, e.Cell, e.Epoch, e.Revocable)
			a.warn(err, "durability proof failed", e.Cell)
			done := Completed{Event: core.EventDurabilityChecked{Op: e.Op, Result: unitResult(err, core.FailureAmbiguous)}}
			if errors.Is(err, ErrStopLostItsProof) {
				done.lost = &lostRun{cell: e.Cell, epoch: e.Epoch, op: e.Op}
			}
			return done
		})
	case core.EffectAwaitDurable:
		if e.Position == NeverProven {
			*immediate = append(*immediate, core.EventDurableReached{Op: e.Op, Result: option.Err[uint64](core.FailureDefinite), Source: core.ProofSourceBucket})
			return
		}
		replica := a.opts.Replica
		a.start("await_durable", e.Op, e.Cell, func(ctx context.Context) Completed {
			if trace.Actor.On() {
				var span *trace.Span
				ctx, span = trace.Actor.Begin(ctx, "actor.output_proof", trace.Op(e.Op), trace.Cell(e.Cell), trace.Epoch(e.Epoch), slog.Uint64("position", e.Position))
				defer span.End()
			}
			position, source, err := replica.AwaitDurable(ctx, e.Cell, e.Epoch, e.Position)
			if err != nil {
				a.warn(err, "output-gate durability proof failed", e.Cell)
				source = core.ProofSourceBucket
			}
			return Completed{Event: core.EventDurableReached{Op: e.Op, Result: toResult(position, err, core.FailureAmbiguous), Source: source}}
		})
	case core.EffectVerifyOwnership:
		node := a.opts.Node
		a.start("verify_ownership", e.Op, e.Cell, func(ctx context.Context) Completed {
			record, err := policyoutcome.Optional(ownership.ReadOwner(ctx, e.Cell))
			result := unitResult(err, core.FailureDefinite)
			if err != nil {
				a.warn(err, "ownership verification failed", e.Cell)
			} else if owner, ok := record.Get(); !ok || owner.Node != option.Some(node) || owner.Epoch != e.Epoch {
				a.log.Warn("the cell is no longer ours; refusing to acknowledge a write in an orphaned epoch",
					"cell", e.Cell, "epoch", e.Epoch)
				result = option.Err[option.Unit](core.FailureDefinite)
			}
			return Completed{Event: core.EventOwnershipVerified{Op: e.Op, Result: result}}
		})
	case core.EffectRelease:
		a.release(e)
	case core.EffectStopRuntime:
		a.stopRuntime(e)
	case core.EffectAbandonEvictionStop:
		if signal := a.abandons[e.Op]; signal != nil {
			signal.Request()
			a.log.Info("a request reached a cell whose eviction is stopping it", "event", "eviction_abandon_requested", "cell", e.Cell)
		}
	case core.EffectAbortAlarm:
		a.log.Warn("the cell was reset while its alarm handler ran; aborting that copy", "event", "alarm_abort_on_reset", "cell", e.Cell, "op", e.Op)
		if trace.Alarm.On() {
			trace.Alarm.Event(context.Background(), "alarm.abort", trace.Cell(e.Cell), trace.Op(e.Op), slog.String("reason", "reset"))
		}
		a.opts.AlarmLedger.StopAsked(e.Cell, e.Op, AlarmStopReset)
		a.opts.Engine.AbortAlarm(e.Cell, e.Op, CancelStopping)
	case core.EffectFireAlarm:
		a.fireAlarm(e)
	case core.EffectComplete:
		a.completeRoute(e, immediate)
	case core.EffectCompleteWorker:
		panic("actor: CompleteWorker without a worker request")
	case core.EffectCloseWebSocket:
		a.refusedSocket(e.Cell)
		a.opts.Sockets.Unregister(e.Websocket)
		*immediate = append(*immediate, core.EventWebSocketClosed{Cell: e.Cell, Websocket: e.Websocket})
	case core.EffectHalt:
		a.halt(e)
	default:
		panic("actor: unknown Effect")
	}
}

const refusedSocketLogEveryMs = 60_000

func (a *Actor) refusedSocket(cell string) {
	a.socketsRefused++
	now := a.opts.Env.MonoMs()
	if a.socketsLogged && now-a.socketsLoggedMs < refusedSocketLogEveryMs {
		return
	}
	a.log.Warn("refused connections: their cell does not run here, is leaving, or its outbound budget is spent",
		"cell", cell, "refused", a.socketsRefused)
	a.socketsRefused, a.socketsLoggedMs, a.socketsLogged = 0, now, true
}

func (a *Actor) warn(err error, what, cell string) {
	if err != nil && !errors.Is(err, ErrReported) {
		a.log.Warn(what, "cell", cell, logline.Error(err))
	}
}

func (a *Actor) readSelfLease(e core.EffectReadSelfNodeLease) {
	lease := a.opts.NodeLease
	a.start("read_self_node_lease", e.Op, "", func(ctx context.Context) Completed {
		return Completed{Event: lease.ReadSelf(ctx, e.Op, e.AuthorityExpiresMs)}
	})
}

func (a *Actor) casLease(e core.EffectCasNodeLease) {
	lease := a.opts.NodeLease
	a.start("cas_node_lease", e.Op, "", func(ctx context.Context) Completed {
		return Completed{Event: lease.Write(ctx, e.Op, e.Guard, e.Record, e.AuthorityExpiresMs)}
	})
}

func (a *Actor) maintainWake(cell string, alarm wake.AlarmSnapshot) { a.coverNote(cell, alarm, false) }

func (a *Actor) coverNote(cell string, alarm wake.AlarmSnapshot, handoff bool) {
	notes := a.opts.Wake
	env, limit, alarms := a.opts.Env, a.opts.OperationDeadlineMs, a.opts.Alarms
	a.start("maintain_wake", 0, cell, func(ctx context.Context) Completed {
		started := env.MonoMs()
		at, _ := alarm.AtMs()
		var published atomic.Pointer[noteProgress]
		published.Store(&noteProgress{alarm: alarm})
		_, finished := within(ctx, env, option.Some(limit), func(ctx context.Context) none {
			progress := noteProgress{alarm: alarm}
			publish := func() { now := progress; published.Store(&now) }
			for backoff := handoffAlarmRetryMs; ; backoff = min(2*backoff, handoffAlarmBackoffMostMs) {
				progress.attempts++
				publish()
				progress.err = notes.Cover(ctx, cell, progress.alarm)
				publish()
				if progress.err == nil || env.Sleep(ctx, backoff) != nil {
					return none{}
				}
				var open bool
				progress.alarm, _, open = alarms.Coverage(cell)
				publish()
				if !open {
					return none{}
				}
			}
		})
		last := *published.Load()
		if !finished {
			a.log.Warn("the alarm's note was not written in time; tidy and the next answer try again", "cell", cell)
		}
		a.warn(last.err, "the alarm's note was not written", cell)
		if trace.Alarm.On() {
			outcome := "done"
			if !finished {
				outcome = "timed_out"
			} else if last.err != nil {
				outcome = "failed"
			}
			trace.Alarm.Event(ctx, "alarm.maintain", append(append([]slog.Attr{trace.Cell(cell)}, versionAttrs(last.alarm)...),
				trace.Outcome(outcome), trace.Err(last.err))...)
		}
		if handoff {
			a.log.Info("refreshed alarm coverage for graceful handoff", "event", "handoff_alarm_coverage",
				"cell", logline.Display(cell), "at_ms", at, "covered", last.err == nil && finished, "attempts", last.attempts,
				"elapsed_ms", arith.SatSubU64(env.MonoMs(), started))
		}
		if ctx.Err() == nil {
			alarms.ConfirmCovered(cell)
		}
		return Completed{}
	})
}

type noteProgress struct {
	attempts int
	alarm    wake.AlarmSnapshot
	err      error
}

func (a *Actor) carryOut(effects []core.Effect, immediate *[]core.Event) {
	for _, effect := range effects {
		if cut, is := effect.(core.EffectCancelCellActivity); is {
			a.opts.DrainPins.Mark(cut.Requests, CancelStopping)
		}
	}
	for _, effect := range effects {
		a.execute(effect, immediate)
	}
}

func (a *Actor) cancelCellActivity(e core.EffectCancelCellActivity, immediate *[]core.Event) {
	if a.handoffs[e.Cell] == nil && a.state.Draining() {
		a.handoffs[e.Cell] = &handoffTiming{nominatedMonoMs: a.monoMs()}
	}
	engine := a.opts.Engine
	running, pinned := a.opts.DrainPins.Cut(e.Requests, CancelStopping)
	for _, id := range running {
		engine.AbortRequest(id, CancelStopping)
	}
	if trace.Actor.On() {
		decide(context.Background(), "cut", trace.Cell(e.Cell), slog.Int("requests", len(e.Requests)),
			slog.Int("pinned", pinned), slog.Int("unpinned", len(e.Requests)-pinned), slog.Int("engine_aborts", len(running)),
			slog.Int("websockets", len(e.Websockets)), slog.Any("alarm_op", e.Alarm), slog.Bool("keep_hibernatable", e.KeepHibernatable),
			slog.Bool("going_away", e.GoingAway))
	}
	if op, firing := e.Alarm.Get(); firing {
		if trace.Alarm.On() {
			trace.Alarm.Event(context.Background(), "alarm.abort", trace.Cell(e.Cell), trace.Op(op), slog.String("reason", "drain"))
		}
		a.opts.AlarmLedger.StopAsked(e.Cell, op, AlarmStopDrain)
		engine.AbortAlarm(e.Cell, op, CancelStopping)
	}
	if len(e.Websockets) > 0 {
		sockets := a.opts.Sockets
		code, reason := uint16(1012), "service restart"
		if e.GoingAway {
			code, reason = 1001, "going away"
		}
		if e.KeepHibernatable {
			for _, socket := range e.Websockets {
				sockets.Close(socket, code, reason)
			}
		} else {
			sockets.CloseScope(e.Cell, code, reason)
		}
		for _, socket := range e.Websockets {
			sockets.Unregister(socket)
		}
		for _, socket := range e.Websockets {
			*immediate = append(*immediate, core.EventWebSocketClosed{Cell: e.Cell, Websocket: socket})
		}
	}
	a.coverAlarm(e.Cell, immediate)
}

func (a *Actor) coverAlarm(cell string, immediate *[]core.Event) {
	alarm, covered := a.observeAlarm(cell)
	*immediate = append(*immediate, a.alarmObserved(cell, alarm, covered))
	if _, armed := alarm.AtMs(); armed && !covered {
		a.coverNote(cell, alarm, true)
	}
}

func (a *Actor) restore(e core.EffectRestore) {
	replica := a.opts.Replica
	before := a.lostRuns[e.Cell]
	a.startTimed("restore", e.Op, e.Cell, stageRestore, func(ctx context.Context) core.Event {
		before.awaitEnd(ctx, a.opts.Env)
		outcome, err := replica.Restore(ctx, e.Cell, e.Spec)
		a.warn(err, "restore failed", e.Cell)
		return core.EventRestoreCompleted{Op: e.Op, Result: toResult(outcome, err, core.FailureDefinite)}
	})
}

func (a *Actor) startRuntime(e core.EffectStartRuntime) {
	engine := a.opts.Engine
	fresh := false
	if timing := a.routes[e.Cell]; timing != nil {
		fresh = timing.fresh.UnwrapOr(false)
	}
	var owed func(ctx context.Context) (lost bool)
	var ref watchRef
	if proof, found := a.owedProofs[e.Cell]; found {
		delete(a.owedProofs, e.Cell)
		if proof.epoch == e.Epoch {
			var lost context.Context
			lost, ref = a.watchProof(e.Cell, proof.engine)
			owed = func(ctx context.Context) bool {
				return a.proveCommitted(ctx, "eviction_given_up", e.Cell, e.Epoch, lost)
			}
		}
	}
	a.starts[e.Cell] = e.Op
	engineOf := make(chan string, 1)
	var unproven *lostRun
	a.startTimed("start_runtime", e.Op, e.Cell, stageIsolateStartup, func(ctx context.Context) core.Event {
		if owed != nil && owed(ctx) {
			unproven = &lostRun{cell: e.Cell, epoch: e.Epoch, op: e.Op}
			return core.EventRuntimeLost{Op: e.Op}
		}
		placed, err := engine.Start(ctx, e.Cell, e.Epoch, fresh)
		if err != nil {
			a.warn(err, "runtime start failed", e.Cell)
			if a.closeFailedStart(ctx, e.Cell, e.Epoch) {
				return core.EventRuntimeLost{Op: e.Op}
			}
			return core.EventRuntimeStarted{Op: e.Op, Result: option.Err[option.Unit](core.FailureDefinite)}
		}
		engineOf <- placed.Engine
		return core.EventRuntimeStarted{Op: e.Op, Isolate: option.Some(placed.Heap), Generation: placed.Generation, Result: option.Ok[core.Failure](option.Unit{})}
	})
	job := &a.out.Jobs[len(a.out.Jobs)-1]
	run := job.run
	job.run = func(ctx context.Context) Completed {
		done := run(ctx)
		done.started = placement{cell: e.Cell, op: e.Op}
		select {
		case done.started.engine = <-engineOf:
		default:
		}
		done.watched, done.lost = ref, unproven
		return done
	}
}

func (a *Actor) closeFailedStart(ctx context.Context, cell string, epoch uint64) (lost bool) {
	replica, env := a.opts.Replica, a.opts.Env
	request := CloseRequest{Cell: cell, Epoch: epoch, Mode: StopRebase, FailedStart: true}
	limit := arith.SatAddU64(env.MonoMs(), a.opts.OperationDeadlineMs)
	for attempt := 1; ; attempt++ {
		err := replica.Close(ctx, request)
		if trace.Actor.On() {
			decide(ctx, "failed_start.close", trace.Cell(cell), trace.Epoch(epoch), slog.String("mode", request.Mode.String()),
				slog.Int("attempt", attempt), trace.Err(err), trace.Outcome(outcome(err)))
		}
		if err == nil {
			return false
		}
		if errors.Is(err, ErrStopLostItsProof) || a.lostItsProof(cell, epoch) {
			a.log.Warn("the replica of a failed start lost its proof with its engine; the cell keeps its record",
				"event", "stop_lost_its_proof", "cell", cell, "epoch", epoch, logline.Error(err))
			return true
		}
		switch {
		case attempt == 1:
			a.log.Warn("the replica of a failed start was not proved and closed; retrying", "cell", cell, "epoch", epoch, logline.Error(err))
		case limit != 0 && env.MonoMs() >= limit:
			limit = 0
			a.log.Error("the replica of a failed start is still not proved and closed; the cell waits for it, and keeps retrying",
				"event", "failed_start_not_closed", "cell", cell, "epoch", epoch, logline.Error(err))
		}
		if env.Sleep(ctx, releaseRetryMs) != nil {
			return false
		}
	}
}

func provesItsRows(cause core.StopCause) bool {
	switch cause.(type) {
	case core.StopCauseEvict, core.StopCauseCleanup:
		return true
	case core.StopCauseReset, core.StopCauseFence, core.StopCauseSwap:
		return false
	}
	return false
}

func (a *Actor) lostItsProof(cell string, epoch uint64) bool {
	return a.opts.Replica.LostItsProof(cell, epoch)
}

func (a *Actor) publish(e core.EffectPublish, immediate *[]core.Event) {
	a.publishes++
	engine := a.opts.Engine
	if a.failPublish {
		a.routeEffectStarted(e.Cell)
		a.failPublish = false
		*immediate = append(*immediate, core.EventPublished{Op: e.Op, Result: option.Err[option.Unit](core.FailureAmbiguous)})
		return
	}
	a.routeEffectStarted(e.Cell)
	env := a.opts.Env
	a.start("publish", e.Op, e.Cell, func(ctx context.Context) Completed {
		started := env.MonoMs()
		err := engine.Publish(ctx, e.Cell, e.Epoch)
		done := Completed{
			Event:  core.EventPublished{Op: e.Op, Result: unitResult(err, core.FailureDefinite)},
			timing: stageTiming{cell: e.Cell, stage: stageRegistryInsert, elapsedUs: elapsedUs(started, env.MonoMs())},
		}
		a.warn(err, "runtime publication failed", e.Cell)
		if err == nil {
			done.published = publication{cell: e.Cell, op: e.Op, epoch: e.Epoch}
		}
		return done
	})
}

func (a *Actor) markPublished(cell string, epoch uint64) {
	a.published[cell] = struct{}{}
	a.finishRoute(cell, "activated", "", a.opts.Node, epoch)
}

func (a *Actor) finishEviction(request uint64, result EvictResult) {
	if reply, ok := a.pendingEvictions[request]; ok {
		delete(a.pendingEvictions, request)
		reply.Send(result)
	}
}

func (a *Actor) release(e core.EffectRelease) {
	result := e.Result
	if a.halted && result.IsOk() {
		a.refusedAfterHalt++
		result = option.Err[option.Unit](core.RequestErrorNodeFenced)
	}
	key := heldKey{request: e.Request, channel: e.Channel}
	if _, captured := a.wsHeld[key]; captured {
		a.wsRelease(key, result.IsOk())
		return
	}
	if reply, ok := a.held[key]; ok {
		delete(a.held, key)
		reply.Send(result)
	}
}

func (a *Actor) stopRuntime(e core.EffectStopRuntime) {
	a.beginHandoffStep(e.Op, e.Cell, handoffStop)
	a.stops++
	delete(a.published, e.Cell)
	engine, replica := a.opts.Engine, a.opts.Replica
	holder := a.engines[e.Cell]
	if _, swap := e.Cause.(core.StopCauseSwap); !swap {
		delete(a.engines, e.Cell)
	}
	delete(a.owedProofs, e.Cell)
	if _, swap := e.Cause.(core.StopCauseSwap); swap {
		lost, ref := a.watchProof(e.Cell, holder)
		release := a.untilReleased(e, option.None[uint64](), func(ctx context.Context) error {
			return engine.SwapOut(ctx, e.Cell, e.Epoch)
		})
		a.start("swap_out", e.Op, e.Cell, func(ctx context.Context) Completed {
			testhooks.Pause("swap.out", e.Cell, func() string { return fmt.Sprintf("epoch=%d", e.Epoch) })
			done := release(ctx)
			if _, stopped := done.Event.(core.EventRuntimeStopped); stopped && a.proveCommitted(ctx, "swap", e.Cell, e.Epoch, lost) {
				done = Completed{Event: core.EventRuntimeLost{Op: e.Op}, lost: &lostRun{cell: e.Cell, epoch: e.Epoch, op: e.Op}}
			}
			done.watched = ref
			return done
		})
		return
	}
	a.unwatchProof(e.Cell)
	request := CloseRequest{Cell: e.Cell, Epoch: e.Epoch}
	switch cause := e.Cause.(type) {
	case core.StopCauseEvict:
		request.Mode = StopEvict
		request.PreserveLocal = !cause.Rebalance
		if e.Bounded {
			request.Abandon = &EvictionAbandon{}
			a.abandons[e.Op] = request.Abandon
		}
		a.opts.Load.AddShed()
	case core.StopCauseCleanup:
		request.Mode = StopRebase
	case core.StopCauseFence:
		request.Mode = StopCloseInPlace
	case core.StopCauseReset:
		request.Mode = StopDiscard
	case core.StopCauseSwap:
		panic("actor: a swap's stop returned above")
	default:
		panic("actor: unknown StopCause")
	}
	deadline := option.None[uint64]()
	if e.Bounded {
		deadline = option.Some(arith.SatAddU64(a.monoMs(), a.opts.OperationDeadlineMs))
	}
	stopped := false
	release := a.untilReleased(e, deadline, func(ctx context.Context) error {
		if !stopped {
			position, err := engine.Stop(ctx, e.Cell, e.Epoch, request.Mode)
			if err != nil {
				return err
			}
			stopped, request.FinalPosition = true, position
		}
		return replica.Close(ctx, request)
	})
	a.start("stop_runtime", e.Op, e.Cell, func(ctx context.Context) Completed {
		done := release(ctx)
		switch done.Event.(type) {
		case core.EventRuntimeStopCancelled, core.EventRuntimeStopFailed:
			if stopped {
				done.owed = owedProof{cell: e.Cell, engine: holder, epoch: e.Epoch}
			}
		case nil, core.EventStartNodeLease, core.EventEngineLost, core.EventRuntimeLost, core.EventSelfNodeLeaseRead,
			core.EventNodeLeaseCasCompleted, core.EventLocalCellsRead, core.EventTimerFired, core.EventRequest,
			core.EventRequestAt, core.EventCapacityRequestAt, core.EventHandoffRequestAt, core.EventWebSocketRequestAt,
			core.EventGateRequestAt, core.EventWorkerRequest, core.EventBeginPreserve, core.EventCancel,
			core.EventActivityFinished, core.EventOutput, core.EventOutputAt, core.EventDurableReached,
			core.EventOwnershipVerified, core.EventWebSocketOpened, core.EventWebSocketClosed, core.EventAlarmObserved,
			core.EventAlarmFinished, core.EventWakeHint, core.EventWakeHintAt, core.EventOwnerRead,
			core.EventNodeLogRecovered, core.EventNudgeNodeLease, core.EventNodeLeaseRead, core.EventCapacityPeersRead,
			core.EventOwnerCasCompleted, core.EventOwnerReleased, core.EventSuccessorAdopted,
			core.EventRestoreCompleted, core.EventRuntimeStarted, core.EventGenerationChanged, core.EventPublished,
			core.EventDurabilityChecked, core.EventRuntimeStopped, core.EventEvict, core.EventEvictRequested,
			core.EventLoadSampled, core.EventInvalidateRemote, core.EventFleetLeasesSampled, core.EventNodeFenced,
			core.EventReleaseAll, core.EventRebalance,
			core.EventSaved:
		}
		return done
	})
}

func (a *Actor) untilReleased(e core.EffectStopRuntime, deadline option.Opt[uint64], release func(context.Context) error) func(context.Context) Completed {
	env := a.opts.Env
	return func(ctx context.Context) Completed {
		for {
			err := release(ctx)
			if trace.Actor.On() {
				decide(ctx, "stop.attempt", trace.Cell(e.Cell), trace.Epoch(e.Epoch), trace.Op(e.Op), slog.Any("cause", e.Cause),
					slog.Bool("bounded", deadline.IsSome()), trace.Err(err), trace.Outcome(outcome(err)))
			}
			if err == nil {
				return Completed{Event: core.EventRuntimeStopped{Op: e.Op}}
			}
			if provesItsRows(e.Cause) && (errors.Is(err, ErrStopLostItsProof) || a.lostItsProof(e.Cell, e.Epoch)) {
				a.log.Warn("the stop lost its proof with the cell's engine; the cell keeps its record",
					"event", "stop_lost_its_proof", "cell", e.Cell, "epoch", e.Epoch, logline.Error(err))
				return Completed{Event: core.EventRuntimeLost{Op: e.Op}}
			}
			if errors.Is(err, ErrEvictionAbandoned) {
				a.log.Info("a request reached the cell before the eviction took it; restarting it in place", "cell", e.Cell, "epoch", e.Epoch)
				return Completed{Event: core.EventRuntimeStopCancelled{Op: e.Op}}
			}
			if limit, bounded := deadline.Get(); bounded && env.MonoMs() >= limit {
				a.log.Warn("the host did not release the cell before the deadline; restarting it in place", "cell", e.Cell, "epoch", e.Epoch, logline.Error(err))
				return Completed{Event: core.EventRuntimeStopFailed{Op: e.Op}}
			}
			a.log.Warn("the host did not release the cell; retrying before reporting it stopped", "cell", e.Cell, "epoch", e.Epoch, logline.Error(err))
			if env.Sleep(ctx, releaseRetryMs) != nil {
				return Completed{}
			}
		}
	}
}

func (a *Actor) fireAlarm(e core.EffectFireAlarm) {
	engine, env, ledger := a.opts.Engine, a.opts.Env, a.opts.AlarmLedger
	draining := a.state.Draining()
	ledger.CopyStarted(e.Cell, e.Op)
	a.start("fire_alarm", e.Op, e.Cell, func(ctx context.Context) Completed {
		pausedMs := deathPause(ledger.EngineDeaths(e.Cell), a.opts.AlarmDeathPauseMaxMs)
		if stopped, err := a.pauseBeforeRun(ctx, e, pausedMs); err != nil || stopped {
			ledger.CopyEnded(e.Cell, e.Op, false)
			if err != nil {
				return Completed{}
			}
			return Completed{Event: core.EventAlarmFinished{
				Op: e.Op, Cell: e.Cell, Epoch: e.Epoch, NowMs: env.WallMs(), NowMonoMs: env.MonoMs(),
				Result: option.Err[core.AlarmFinishedOutcome](core.FailureDefinite),
			}}
		}
		ctx, run := trace.Alarm.Begin(ctx, "alarm.run", trace.Cell(e.Cell), trace.Epoch(e.Epoch), trace.Op(e.Op),
			slog.Int64("scheduled_ms", e.ScheduledMs), slog.Bool("draining", draining), slog.Uint64("death_pause_ms", pausedMs))
		started := env.MonoMs()
		backstop := newAlarmBackstop(started, a.opts.OperationDeadlineMs, a.opts.HandlerBudgetMs, a.opts.AlarmRunMs, a.opts.BucketCeilingMs)
		type answer struct {
			result                  option.Result[core.AlarmFinishedOutcome, core.Failure]
			notAdmitted, engineLost bool
		}
		dispatch := func() (Task, *answer) {
			got := new(answer)
			return env.Go(ctx, func(ctx context.Context) {
				outcome, err := engine.FireAlarm(ctx, e.Op, e.Cell, e.Epoch, e.ScheduledMs)
				if got.notAdmitted = errors.Is(err, ErrAlarmNotAdmitted); !got.notAdmitted {
					a.warn(err, "alarm dispatch failed", e.Cell)
				}
				got.engineLost = errors.Is(err, ErrAlarmEngineLost)
				got.result = toResult(outcome, err, core.FailureDefinite)
			}), got
		}
		task, got := dispatch()
		defer func() {
			if task != nil {
				task.Cancel()
			}
		}()
		result := option.Err[core.AlarmFinishedOutcome](core.FailureAmbiguous)
		ordinaryMs := uint64(0)
		if workflows.IsInstance(e.Cell) {
			ordinaryMs = a.opts.AlarmRunMs
		}
		overran, resent, lost := false, false, false
		refused, pauseMs := 0, uint64(0)
	waiting:
		for {
			waited := backstop.wait()
			paused := task == nil
			if paused {
				waited = min(waited, pauseMs)
				if env.Sleep(ctx, waited) != nil {
					ledger.CopyEnded(e.Cell, e.Op, false)
					return Completed{}
				}
			} else if task.Wait(ctx, option.Some(waited)) {
				if _, stopping := ledger.StopAskedAt(e.Cell, e.Op); got.notAdmitted && !stopping && !backstop.neverAdmitted(env.MonoMs()) {
					if refused++; refused == 1 {
						a.log.Info("the engine did not admit the alarm run; asking again, backed off",
							"event", "alarm_run_not_admitted", "cell", e.Cell, "op", e.Op)
					}
					task, pauseMs = nil, backstop.refusedPause(refused)
					continue
				}
				result = got.result
				break
			}
			if ctx.Err() != nil {
				ledger.CopyEnded(e.Cell, e.Op, false)
				return Completed{}
			}
			if task == nil {
				if _, stopping := ledger.StopAskedAt(e.Cell, e.Op); stopping {
					result = got.result
					break
				}
				if pauseMs = arith.SatSubU64(pauseMs, waited); pauseMs == 0 {
					backstop.sentAgain(env.MonoMs())
					task, got = dispatch()
				}
			}
			now := env.MonoMs()
			elapsed := arith.SatSubU64(now, started)
			stopAskedMs, stopAsked := ledger.StopAskedAt(e.Cell, e.Op)
			step := backstop.after(now, waited, stopAskedMs, stopAsked)
			if trace.Actor.On() {
				decide(ctx, "alarm.waiting", trace.Cell(e.Cell), trace.Op(e.Op), slog.Uint64("elapsed_ms", elapsed),
					slog.Uint64("budget_ms", backstop.budgetMs), slog.Uint64("deadline_ms", backstop.deadlineMs),
					slog.Uint64("give_up_ms", backstop.giveUpMs), slog.Bool("stop_asked", stopAsked), slog.Int("refused", refused),
					slog.Bool("abort", step == backstopAbort), slog.Bool("relay", step == backstopRelay), slog.Bool("give_up", step == backstopGiveUp))
			}
			if !overran && !paused && elapsed >= ordinaryMs {
				overran = true
				ledger.RanLong()
				a.log.Warn("alarm handler still running past the operation deadline; it is not fired again while it runs",
					"event", "alarm_running_long", "cell", e.Cell, "op", e.Op, "elapsed_ms", elapsed)
			}
			switch step {
			case backstopAbort:
				if !resent {
					resent = true
					ledger.AbortResent()
					ledger.StopAsked(e.Cell, e.Op, AlarmStopBudget)
					a.log.Warn("alarm handler unanswered past its budget; re-sending the abort each deadline",
						"event", "alarm_abort_resent", "cell", e.Cell, "op", e.Op, "elapsed_ms", elapsed,
						"budget_ms", backstop.budgetMs, "end", alarmRunEnd)
				}
				engine.AbortAlarm(e.Cell, e.Op, CancelStopping)
			case backstopGiveUp:
				ledger.AnswerLost()
				lost = true
				a.log.Warn("alarm handler never answered past its abort; settling it as failed",
					"event", "alarm_answer_lost", "cell", e.Cell, "op", e.Op, "elapsed_ms", elapsed,
					"since_abort_ms", arith.SatSubU64(now, backstop.abortedMs), "end", alarmRunEnd)
				break waiting
			case backstopRelay:
				engine.AbortAlarm(e.Cell, e.Op, CancelStopping)
			case backstopWait:
			}
		}
		stop := ledger.StopReasonOf(e.Cell, e.Op)
		died := !lost && task != nil && got.engineLost && (stop == alarmNotStopped || stop == AlarmStopEngineLost)
		ledger.CopyEnded(e.Cell, e.Op, result.IsOk())
		if lost || !got.engineLost || died {
			ledger.RunEnded(e.Cell, died)
		}
		if run.On() {
			attrs := []slog.Attr{slog.Bool("overran", overran), slog.Bool("abort_resent", resent), slog.Int("refused", refused)}
			if outcome, ok := result.Get(); ok {
				attrs = append(attrs, trace.Outcome("answered"), slog.Bool("covered", outcome.Covered),
					slog.Bool("wrote", outcome.Position.IsSome()))
				attrs = append(attrs, versionAttrs(outcome.Alarm)...)
			} else if lost {
				attrs = append(attrs, trace.Outcome("lost"), slog.String("end", alarmRunEnd))
			} else {
				attrs = append(attrs, trace.Outcome("failed"))
			}
			run.End(attrs...)
		}
		if overran {
			a.log.Warn("an alarm handler that overran its operation deadline has finished", "event", "alarm_finished_after_overrun",
				"cell", e.Cell, "op", e.Op, "elapsed_ms", arith.SatSubU64(env.MonoMs(), started), "ok", result.IsOk())
		}
		return Completed{Event: core.EventAlarmFinished{
			Op: e.Op, Cell: e.Cell, Epoch: e.Epoch, NowMs: env.WallMs(), NowMonoMs: env.MonoMs(), Result: result,
		}}
	})
}

func (a *Actor) pauseBeforeRun(ctx context.Context, e core.EffectFireAlarm, pauseMs uint64) (stopped bool, err error) {
	if pauseMs == 0 {
		return false, nil
	}
	ledger := a.opts.AlarmLedger
	a.log.Info("the alarm's last runs died with their engine; its next run waits first",
		"event", "alarm_run_paused_after_engine_deaths", "cell", e.Cell, "op", e.Op,
		"engine_deaths", ledger.EngineDeaths(e.Cell), "pause_ms", pauseMs)
	for left := pauseMs; ; {
		if _, stopping := ledger.StopAskedAt(e.Cell, e.Op); stopping || left == 0 {
			return stopping, nil
		}
		step := min(left, pauseLookMs)
		if err := a.opts.Env.Sleep(ctx, step); err != nil {
			return false, err
		}
		left -= step
	}
}

var alarmRunEnd = policyline.Name(policyline.OwnLimit{Whose: policyline.AlarmRun})

func (a *Actor) completeRoute(e core.EffectComplete, immediate *[]core.Event) {
	route, ok := e.Result.Get()
	if cell, waiting := a.requestCells[e.Request]; waiting {
		delete(a.requestCells, e.Request)
		switch route := route.(type) {
		case core.RouteRemote:
			a.finishRoute(cell, "remote_owner", "", route.Node, route.Epoch)
		case core.RouteLocal:
			a.finishRoute(cell, "resident_after_wait", "", "", 0)
		default:
			a.finishRoute(cell, "route_error", requestErrorPhase(e.Result.Err), "", 0)
		}
	}
	reply, waiting := a.pending[e.Request]
	if !waiting {
		return
	}
	delete(a.pending, e.Request)
	result := option.Err[Routed](e.Result.Err)
	if ok {
		result = option.Ok[core.RequestError](Routed{Request: e.Request, Route: route})
	}
	_, local := route.(core.RouteLocal)
	if local {
		a.opts.DrainPins.Reserve(e.Request)
	}
	if !reply.Send(result) && local {
		a.opts.DrainPins.Unpin(e.Request)
		*immediate = append(*immediate, core.EventActivityFinished{Request: e.Request})
	}
}

func (a *Actor) halt(e core.EffectHalt) {
	reason := e.Reason.String()
	if a.lostReason != "" {
		reason = a.lostReason
	} else {
		switch e.Reason {
		case core.HaltReasonNodeLeaseExpired:
			a.log.Warn("SELF-FENCE: node lease not renewed within TTL — halting", "event", "node_lease_watchdog_fence", "code", e.Code)
		case core.HaltReasonNodeLeaseMissing:
			a.log.Warn("SELF-FENCE: node lease record is missing — halting", "event", "node_lease_record_missing_fence", "code", e.Code)
		case core.HaltReasonNodeLeaseMismatch:
			a.log.Warn("SELF-FENCE: node lease record no longer matches this process — halting", "event", "node_lease_record_mismatch_fence", "code", e.Code)
		}
	}
	if trace.Actor.On() {
		decide(context.Background(), "halt", slog.Int("code", int(e.Code)), slog.String("reason", reason), slog.Bool("again", a.halted))
	}
	if a.halted {
		return
	}
	a.halted = true
	a.opts.Halt(e.Code, reason)
}

func requestErrorPhase(err core.RequestError) string {
	switch err {
	case core.RequestErrorNodeUnavailable, core.RequestErrorNodeFenced:
		return "node_authority"
	case core.RequestErrorResolveFailed, core.RequestErrorPeerIncompatible:
		return "ownership_lookup"
	case core.RequestErrorCapacityExhausted:
		return "capacity_wait"
	case core.RequestErrorAcquireFailed:
		return "ownership_acquire"
	case core.RequestErrorRestoreFailed:
		return "restore"
	case core.RequestErrorRuntimeFailed:
		return "isolate_startup"
	case core.RequestErrorPublishFailed:
		return "registry_insert"
	case core.RequestErrorDurabilityUnproven:
		return "output_gate"
	}
	return "unknown"
}
