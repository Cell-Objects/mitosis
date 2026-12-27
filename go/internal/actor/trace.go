package actor

import (
	"context"
	"log/slog"
	"reflect"

	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
	policyoutcome "github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
	"github.com/Cell-Objects/mitosis-go/go/internal/services/wake"
	"github.com/Cell-Objects/mitosis-go/go/internal/trace"
)

func (a *Actor) onEvent(event core.Event) []core.Effect {
	traced := trace.Core.On()
	ctx := context.Background()
	if traced {
		trace.Core.Event(ctx, "core.event", append(correlation(event), trace.In(event))...)
	}
	wallMs := a.wallMs()
	effects := a.opts.Recorder.Watch(event, wallMs, func() []core.Effect { return a.state.Step(event, wallMs) })
	if trace.Alarm.On() {
		a.traceAlarm(event, effects)
	}
	if !traced {
		return effects
	}
	return a.traceEffects(ctx, event, effects)
}

func (a *Actor) traceEffects(ctx context.Context, event core.Event, effects []core.Effect) []core.Effect {
	for i, effect := range effects {
		fields := correlation(effect)
		if _, release := effect.(core.EffectRelease); release {
			fields = append(fields, slog.String("cause_event", reflect.TypeOf(event).Name()))
			if cause, ok := event.(core.EventDurableReached); ok {
				fields = append(fields, slog.Uint64("proof_op", cause.Op))
			}
			if cause, ok := event.(core.EventOwnershipVerified); ok {
				fields = append(fields, slog.Uint64("proof_op", cause.Op))
			}
		}
		trace.Core.Event(ctx, "core.effect", append(fields, slog.Int("n", i), trace.Out(effect))...)
	}
	if !trace.Core.Asked() {
		return effects
	}
	if err := a.state.Validate(); err != nil {
		trace.Core.Event(ctx, "core.invalid", slog.String("event", reflect.TypeOf(event).Name()), trace.Err(err))
	}
	return effects
}

func correlation(v any) []slog.Attr {
	rv := reflect.Indirect(reflect.ValueOf(v))
	if rv.Kind() != reflect.Struct {
		return nil
	}
	attrs := []slog.Attr{slog.String("type", rv.Type().Name())}
	field := func(name string) (reflect.Value, bool) {
		f := rv.FieldByName(name)
		return f, f.IsValid()
	}
	if f, ok := field("Cell"); ok && f.Kind() == reflect.String {
		attrs = append(attrs, trace.Cell(f.String()))
	}
	for _, name := range []string{"Request", "RequestId", "Req"} {
		if f, ok := field(name); ok && f.Kind() == reflect.Uint64 {
			attrs = append(attrs, trace.CoreReq(f.Uint()))
			break
		}
	}
	if f, ok := field("Epoch"); ok && f.Kind() == reflect.Uint64 {
		attrs = append(attrs, trace.Epoch(f.Uint()))
	}
	if f, ok := field("Op"); ok && f.Kind() == reflect.Uint64 {
		attrs = append(attrs, trace.Op(f.Uint()))
	}
	return attrs
}

func traceHandler[T any](ctx context.Context, activity *Activity, handler func(context.Context) (Answer[T], error)) (context.Context, func(context.Context) (Answer[T], error)) {
	if !trace.Actor.On() || activity == nil {
		return ctx, handler
	}
	ctx, span := trace.Actor.Begin(ctx, "actor.run_local", trace.Cell(activity.cell), trace.CoreReq(activity.request))
	return ctx, func(ctx context.Context) (Answer[T], error) {
		answer, err := handler(ctx)
		span.End(slog.Bool("sampled", answer.Sampled), slog.Any("write", answer.Write), slog.Any("observed", answer.Observed),
			trace.Out(answer.Value), trace.Err(err), trace.Outcome(outcome(err)))
		return answer, err
	}
}

func tracePorts(opts Options) Options {
	if !trace.Actor.On() {
		return opts
	}
	opts.Engine = tracedEngine{opts.Engine}
	opts.Replica = tracedReplica{opts.Replica}
	opts.Ownership = tracedOwnership{opts.Ownership}
	opts.NodeLease = tracedNodeLease{opts.NodeLease}
	opts.LogRecovery = tracedLogRecovery{opts.LogRecovery}
	opts.Peers = tracedPeers{opts.Peers}
	opts.Wake = tracedWake{opts.Wake}
	opts.Alarms = tracedAlarms{opts.Alarms}
	opts.Sockets = tracedSockets{opts.Sockets}
	opts.Load = tracedLoad{opts.Load}
	return opts
}

func call[T any](ctx context.Context, name string, args []slog.Attr, fn func(context.Context) (T, error)) (T, error) {
	ctx, span := trace.Actor.Begin(ctx, "port."+name, args...)
	out, err := fn(ctx)
	span.End(trace.Out(out), trace.Err(err), trace.Outcome(outcome(err)))
	return out, err
}

func outcome(err error) string {
	if err != nil {
		return "error"
	}
	return "ok"
}

func decide(ctx context.Context, name string, attrs ...slog.Attr) {
	trace.Actor.Event(ctx, "actor."+name, attrs...)
}

func traceTypeName(v any) string {
	if v == nil {
		return ""
	}
	return reflect.TypeOf(v).Name()
}

func begin(ctx context.Context, name string, attrs ...slog.Attr) (context.Context, *trace.Span) {
	if !trace.Actor.On() {
		return ctx, nil
	}
	return trace.Actor.Begin(ctx, "actor."+name, attrs...)
}

func signal(name string, attrs ...slog.Attr) {
	trace.Actor.Event(context.Background(), "port."+name, attrs...)
}

type none struct{}

type tracedEngine struct{ Engine }

func (t tracedEngine) Start(ctx context.Context, cell string, epoch uint64, fresh bool) (Placement, error) {
	return call(ctx, "engine.start", []slog.Attr{trace.Cell(cell), trace.Epoch(epoch), slog.Bool("fresh", fresh)},
		func(ctx context.Context) (Placement, error) { return t.Engine.Start(ctx, cell, epoch, fresh) })
}

func (t tracedEngine) Publish(ctx context.Context, cell string, epoch uint64) error {
	_, err := call(ctx, "engine.publish", []slog.Attr{trace.Cell(cell), trace.Epoch(epoch)},
		func(ctx context.Context) (none, error) { return none{}, t.Engine.Publish(ctx, cell, epoch) })
	return err
}

func (t tracedEngine) SwapOut(ctx context.Context, cell string, epoch uint64) error {
	_, err := call(ctx, "engine.swap_out", []slog.Attr{trace.Cell(cell), trace.Epoch(epoch)},
		func(ctx context.Context) (none, error) { return none{}, t.Engine.SwapOut(ctx, cell, epoch) })
	return err
}

func (t tracedEngine) Stop(ctx context.Context, cell string, epoch uint64, mode StopMode) (option.Opt[uint64], error) {
	return call(ctx, "engine.stop", []slog.Attr{trace.Cell(cell), trace.Epoch(epoch), slog.String("mode", mode.String())},
		func(ctx context.Context) (option.Opt[uint64], error) { return t.Engine.Stop(ctx, cell, epoch, mode) })
}

func (t tracedEngine) FireAlarm(ctx context.Context, op core.OpId, cell string, epoch uint64, scheduledMs int64) (core.AlarmFinishedOutcome, error) {
	return call(ctx, "engine.fire_alarm", []slog.Attr{trace.Op(op), trace.Cell(cell), trace.Epoch(epoch), slog.Int64("scheduled_ms", scheduledMs)},
		func(ctx context.Context) (core.AlarmFinishedOutcome, error) {
			return t.Engine.FireAlarm(ctx, op, cell, epoch, scheduledMs)
		})
}

func (t tracedEngine) StopComes(cell string) {
	signal("engine.stop_comes", trace.Cell(cell))
	t.Engine.StopComes(cell)
}

func (t tracedEngine) AbortAlarm(cell string, op core.OpId, reason CancelReason) {
	signal("engine.abort_alarm", trace.Cell(cell), trace.Op(op), slog.String("reason", reason.String()))
	t.Engine.AbortAlarm(cell, op, reason)
}

func (t tracedEngine) AbortRequest(id ClientRequestID, reason CancelReason) {
	signal("engine.abort_request", trace.ReqID(uint64(id)), slog.String("reason", reason.String()))
	t.Engine.AbortRequest(id, reason)
}

type tracedReplica struct{ Replica }

func (t tracedReplica) LocalCells(ctx context.Context) ([]core.LocalCell, error) {
	return call(ctx, "replica.local_cells", nil, t.Replica.LocalCells)
}

func (t tracedReplica) Restore(ctx context.Context, cell string, spec core.RestoreSpec) (core.RestoreOutcome, error) {
	return call(ctx, "replica.restore", []slog.Attr{trace.Cell(cell), trace.In(spec)},
		func(ctx context.Context) (core.RestoreOutcome, error) { return t.Replica.Restore(ctx, cell, spec) })
}

func (t tracedReplica) EnsureDurable(ctx context.Context, cell string, epoch uint64, revocable bool) error {
	_, err := call(ctx, "replica.ensure_durable", []slog.Attr{trace.Cell(cell), trace.Epoch(epoch), slog.Bool("revocable", revocable)},
		func(ctx context.Context) (none, error) {
			return none{}, t.Replica.EnsureDurable(ctx, cell, epoch, revocable)
		})
	return err
}

type proved struct {
	Position uint64
	Source   core.ProofSource
}

func (t tracedReplica) AwaitDurable(ctx context.Context, cell string, epoch, position uint64) (uint64, core.ProofSource, error) {
	out, err := call(ctx, "replica.await_durable", []slog.Attr{trace.Cell(cell), trace.Epoch(epoch), slog.Uint64("position", position)},
		func(ctx context.Context) (proved, error) {
			at, source, err := t.Replica.AwaitDurable(ctx, cell, epoch, position)
			return proved{at, source}, err
		})
	return out.Position, out.Source, err
}

func (t tracedReplica) Close(ctx context.Context, request CloseRequest) error {
	_, err := call(ctx, "replica.close", []slog.Attr{trace.Cell(request.Cell), trace.Epoch(request.Epoch), trace.In(request)},
		func(ctx context.Context) (none, error) { return none{}, t.Replica.Close(ctx, request) })
	return err
}

func traceRead[T any](ctx context.Context, name string, key slog.Attr, read func(context.Context) policyoutcome.Read[T]) policyoutcome.Read[T] {
	ctx, span := trace.Actor.Begin(ctx, "port."+name, key)
	result := read(ctx)
	record, err := policyoutcome.Optional(result)
	span.End(trace.Out(record), trace.Err(err), trace.Outcome(outcome(err)))
	return result
}

type tracedOwnership struct{ Ownership }

func (t tracedOwnership) ReadOwner(ctx context.Context, cell string) policyoutcome.Read[core.OwnerRecord] {
	return traceRead(ctx, "ownership.read_owner", trace.Cell(cell), func(ctx context.Context) policyoutcome.Read[core.OwnerRecord] {
		return t.Ownership.ReadOwner(ctx, cell)
	})
}

func (t tracedOwnership) ReadOwnerForClaim(ctx context.Context, cell string) policyoutcome.Read[core.OwnerRecord] {
	return traceRead(ctx, "ownership.read_owner_for_claim", trace.Cell(cell), func(ctx context.Context) policyoutcome.Read[core.OwnerRecord] {
		return t.Ownership.ReadOwnerForClaim(ctx, cell)
	})
}

func (t tracedOwnership) ReadNodeLease(ctx context.Context, node string) policyoutcome.Read[core.NodeLeaseRecord] {
	return traceRead(ctx, "ownership.read_node_lease", trace.Peer(node), func(ctx context.Context) policyoutcome.Read[core.NodeLeaseRecord] {
		return t.Ownership.ReadNodeLease(ctx, node)
	})
}

func (t tracedOwnership) CasOwner(ctx context.Context, cell string, guard core.CasGuard, epoch uint64) (core.CasOutcome, error) {
	return call(ctx, "ownership.cas_owner", []slog.Attr{trace.Cell(cell), trace.Epoch(epoch), trace.In(guard)},
		func(ctx context.Context) (core.CasOutcome, error) {
			return t.Ownership.CasOwner(ctx, cell, guard, epoch)
		})
}

func (t tracedOwnership) ReleaseOwner(ctx context.Context, cell string, epoch uint64) (core.CasOutcome, error) {
	return call(ctx, "ownership.release_owner", []slog.Attr{trace.Cell(cell), trace.Epoch(epoch)},
		func(ctx context.Context) (core.CasOutcome, error) { return t.Ownership.ReleaseOwner(ctx, cell, epoch) })
}

func (t tracedOwnership) CapacityPeers(ctx context.Context) ([]core.CapacityPeer, error) {
	return call(ctx, "ownership.capacity_peers", nil, t.Ownership.CapacityPeers)
}

type capacityView struct {
	SampledMs uint64
	Peers     []core.CapacityPeer
}

func (t tracedOwnership) CapacityView(ctx context.Context) (uint64, []core.CapacityPeer, error) {
	out, err := call(ctx, "ownership.capacity_view", nil, func(ctx context.Context) (capacityView, error) {
		sampled, peers, err := t.Ownership.CapacityView(ctx)
		return capacityView{sampled, peers}, err
	})
	return out.SampledMs, out.Peers, err
}

type tracedNodeLease struct{ NodeLease }

func (t tracedNodeLease) ReadSelf(ctx context.Context, op core.OpId, authorityExpiresMs option.Opt[uint64]) core.EventSelfNodeLeaseRead {
	out, _ := call(ctx, "node_lease.read_self", []slog.Attr{trace.Op(op), slog.Any("authority_expires_ms", authorityExpiresMs)},
		func(ctx context.Context) (core.EventSelfNodeLeaseRead, error) {
			return t.NodeLease.ReadSelf(ctx, op, authorityExpiresMs), nil
		})
	return out
}

func (t tracedNodeLease) Write(ctx context.Context, op core.OpId, guard core.CasGuard, record core.NodeLeaseRecord, authorityExpiresMs option.Opt[uint64]) core.EventNodeLeaseCasCompleted {
	out, _ := call(ctx, "node_lease.write", []slog.Attr{trace.Op(op), slog.Any("guard", guard), trace.In(record),
		slog.Any("authority_expires_ms", authorityExpiresMs)},
		func(ctx context.Context) (core.EventNodeLeaseCasCompleted, error) {
			return t.NodeLease.Write(ctx, op, guard, record, authorityExpiresMs), nil
		})
	return out
}

type tracedLogRecovery struct{ LogRecovery }

func (t tracedLogRecovery) EnsureRecovered(ctx context.Context, owner string) error {
	_, err := call(ctx, "log_recovery.ensure_recovered", []slog.Attr{trace.Peer(owner)},
		func(ctx context.Context) (none, error) { return none{}, t.LogRecovery.EnsureRecovered(ctx, owner) })
	return err
}

type tracedPeers struct{ Peers }

func (t tracedPeers) Handoff(ctx context.Context, target core.AdoptedCell, request HandoffRequest) (HandoffAttempt, error) {
	return call(ctx, "peers.handoff", []slog.Attr{trace.Peer(target.Node), trace.Cell(request.Cell), slog.Any("target", target), trace.In(request)},
		func(ctx context.Context) (HandoffAttempt, error) { return t.Peers.Handoff(ctx, target, request) })
}

type tracedWake struct{ Wake }

func (t tracedWake) Cover(ctx context.Context, cell string, alarm wake.AlarmSnapshot) error {
	_, err := call(ctx, "wake.cover", []slog.Attr{trace.Cell(cell), trace.In(alarm)},
		func(ctx context.Context) (none, error) { return none{}, t.Wake.Cover(ctx, cell, alarm) })
	return err
}

type tracedAlarms struct{ Alarms }

func (t tracedAlarms) WithAlarm(cell string, fn func(alarm wake.AlarmSnapshot, covered bool)) {
	t.Alarms.WithAlarm(cell, func(alarm wake.AlarmSnapshot, covered bool) {
		signal("alarms.with_alarm", trace.Cell(cell), trace.Out(alarm), slog.Bool("covered", covered))
		fn(alarm, covered)
	})
}

func (t tracedAlarms) Coverage(cell string) (wake.AlarmSnapshot, bool, bool) {
	return t.Alarms.Coverage(cell)
}

func (t tracedAlarms) ConfirmCovered(cell string) {
	signal("alarms.confirm_covered", trace.Cell(cell))
	t.Alarms.ConfirmCovered(cell)
}

type tracedSockets struct{ Sockets }

func (t tracedSockets) Close(id uint64, code uint16, reason string) {
	signal("sockets.close", slog.Uint64("socket", id), slog.Int("code", int(code)), slog.String("reason", reason))
	t.Sockets.Close(id, code, reason)
}

func (t tracedSockets) CloseScope(cell string, code uint16, reason string) {
	signal("sockets.close_scope", trace.Cell(cell), slog.Int("code", int(code)), slog.String("reason", reason))
	t.Sockets.CloseScope(cell, code, reason)
}

func (t tracedSockets) Unregister(id uint64) {
	signal("sockets.unregister", slog.Uint64("socket", id))
	t.Sockets.Unregister(id)
}

type tracedLoad struct{ LoadBoard }

func (t tracedLoad) Store(load NodeLoad) {
	signal("load.store", trace.In(load))
	t.LoadBoard.Store(load)
}

func (t tracedLoad) AddShed() {
	signal("load.add_shed")
	t.LoadBoard.AddShed()
}
