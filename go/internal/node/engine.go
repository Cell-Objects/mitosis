package node

import (
	"context"
	"errors"
	"fmt"
	"os"

	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/engine/conn"
	"github.com/Cell-Objects/mitosis-go/go/internal/engine/wire"
	"github.com/Cell-Objects/mitosis-go/go/internal/enginehost"
	"github.com/Cell-Objects/mitosis-go/go/internal/ingress"
	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/parts"
)

func (n *Node) startEngines(config Config, oomScoreAdd int) error {
	for _, slot := range n.slots.engines {
		spec := config.Engine
		spec.Class, spec.OOMScoreAdd = slot.class, oomScoreAdd
		spec.ID, spec.Node, spec.Region, spec.DataDir = slot.name, config.Name, config.Region, slot.dir(config.Engine.DataDir)
		if slot.idle > 0 {
			entries, err := os.ReadDir(slot.replica.config.Watch)
			if err != nil {
				return err
			}
			spec.OnDemand = len(entries) == 0
		}
		var err error
		if slot.process, err = n.host.Start(spec, n.engineOptions(config, slot)); err != nil {
			return err
		}
	}
	return nil
}

func (n *Node) awaitEngines(ctx context.Context) error {
	started := 0
	var startErr error
	for _, slot := range n.slots.engines {
		if slot.process.Cold() {
			started++
			continue
		}
		if _, err := slot.process.Wait(ctx); err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if !n.slots.dedicated() {
				return err
			}
			startErr = errors.Join(startErr, fmt.Errorf("engine %s: %w", slot.name, err))
			continue
		}
		started++
	}
	if started == 0 {
		return startErr
	}
	return nil
}

func (n *Node) prepare(ctx context.Context, engine *engineSlot, instance *enginehost.Instance) (err error) {
	defer func() {
		if missing := (*parts.MissingError)(nil); errors.As(err, &missing) {
			err = &enginehost.PermanentError{Err: missing}
		}
	}()
	defer parts.Refuse(&err)
	at := engine.at(instance)
	n.cells.sockets.Range(instance.Node, instance.FirstWsId)
	if n.slots.dedicated() {
		engine.pressured.Store(nil)
		engine.heaps.Store(&engineHeaps{engine: at.id, next: &n.cells.nextHeap, ids: make(map[uint64]core.HeapId)})
	}
	engine.replica.attach(ctx, at)
	n.cells.tellFleetClock(ctx, instance)
	for _, app := range engine.loadedApps() {
		app.loading.Lock()
		var err error
		if app.deployed != nil {
			err = n.install(ctx, app, instance, app.deployed)
			var refused *enginehost.PermanentError
			switch {
			case err == nil:
				engine.replica.serving(at.id)
			case n.slots.dedicated() && errors.As(err, &refused):
				n.refuseOnRestart(app, instance, err)
				err = nil
			}
		}
		app.loading.Unlock()
		if err != nil {
			return err
		}
	}
	return nil
}

func (n *Node) refuseOnRestart(app *appSlot, instance *enginehost.Instance, err error) {
	outcome := ingress.Reload{Outcome: "failed", Version: app.deployed.primary.version, Prefix: app.deployed.primary.prefix, Error: logline.Chain(err)}
	app.log.Error("the deployment did not build on the new engine process; this app is refused and the others of the engine serve",
		"event", "deployment_adoption_failed", "engine", instance.ID,
		"version", logline.Display(outcome.Version), "prefix", logline.Display(outcome.Prefix), logline.ErrorText(outcome.Error))
	app.failed = &refusedDeployment{app.deployed.pointer, outcome}
	app.current.Store(nil)
}

func orphaned(engine *conn.Node, m *wire.FromEngine) {
	if m.GetFetchWorkerReply().GetResponse().GetWebsocket().GetWorkerWsId() == 0 {
		return
	}
	abort := &wire.Abort{Target: &wire.Abort_TargetOp{TargetOp: m.GetOp()}, Reason: wire.AbortReason_ABORT_REASON_DISCONNECTED}
	_ = engine.Send(context.Background(), &wire.ToEngine{Msg: &wire.ToEngine_Abort{Abort: abort}})
}

func (n *Node) engineOptions(config Config, slot *engineSlot) enginehost.Options {
	log := n.log
	if app := slot.alone(); app != nil {
		log = app.log
	}
	return connect(n.parts, enginehost.Options{
		Log: log, Timing: config.EngineTiming, Output: slot.output(config.EngineOutput),
		Prepare: func(ctx context.Context, i *enginehost.Instance) error { return n.prepare(ctx, slot, i) },
		Handle:  func(ctx context.Context, i *enginehost.Instance, m *wire.FromEngine) { n.handle(ctx, slot, i, m) },
		Orphan:  func(instance *enginehost.Instance, m *wire.FromEngine) { orphaned(instance.Node, m) },
		Serve: func(ctx context.Context, instance *enginehost.Instance, request *conn.Request[*wire.FromEngine]) func() {
			return n.cells.serve(ctx, slot.at(instance), request)
		},
		Ended: func(instance *enginehost.Instance, owner conn.Owner) { n.cells.host.Ended(instance.Node, owner) },
		Invalid: func(instance *enginehost.Instance, message *wire.FromEngine, why *conn.Refusal) {
			n.cells.invalid(slot.at(instance), message, why)
		},
		Trace:   n.trace(),
		Allowed: func(cell string) bool { return cell == "" || n.holds(slot, cell) },
		Lost: func(instance *enginehost.Instance, cause error) {
			n.cells.lost(slot.at(instance), cause)
		},
	})
}

func (s *engineSlot) at(instance *enginehost.Instance) placed {
	return placed{node: instance.Node, id: instance.ID, replica: s.replica, log: s.log}
}

func (n *Node) holds(engine *engineSlot, cell string) bool {
	return engine.replica.allowed(cell) || n.cells.host.Resident(cell) && n.slotOwns(engine, cell)
}

func (n *Node) handle(ctx context.Context, slot *engineSlot, instance *enginehost.Instance, message *wire.FromEngine) {
	if record := message.GetConsoleRecord(); record != nil {
		if n.config.Console != nil {
			n.config.Console(n.consoleLine(slot, record))
		}
		return
	}
	if hit := message.GetCpuLimitHit(); hit != nil {
		n.cpuLimitHit(slot, hit)
		return
	}
	n.cells.route(ctx, slot.at(instance), message)
}

func (n *Node) trace() func(*enginehost.Instance, *wire.FromEngine) {
	if !n.config.TraceEngine {
		return nil
	}
	return func(instance *enginehost.Instance, message *wire.FromEngine) {
		record := []any{"event", "engine_message", "engine", instance.ID, "kind", enginehost.KindOf(message),
			"cell", message.GetCell(), "epoch", message.GetEpoch(), "req_id", message.GetReqId(), "op", message.GetOp()}
		n.log.Info("engine message", append(record, tracedPosition(message)...)...)
	}
}

func tracedPosition(message *wire.FromEngine) []any {
	at := func(pos *wire.LtxPos, known bool) []any {
		return []any{"txid", pos.GetTxid(), "checksum", fmt.Sprintf("%016x", pos.GetPostApplyChecksum()), "known", known}
	}
	switch {
	case message.GetOpenCaptureReply() != nil:
		return at(message.GetOpenCaptureReply().GetSeedPos(), message.GetOpenCaptureReply().GetKnown())
	case message.GetCloseCaptureReply() != nil:
		return at(message.GetCloseCaptureReply().GetPos(), message.GetCloseCaptureReply().GetKnown())
	case message.GetCaptureDone() != nil:
		return at(message.GetCaptureDone().GetPos(), message.GetCaptureDone().GetError() == nil)
	case message.GetReleaseCellReply() != nil && message.GetReleaseCellReply().FinalPosition != nil:
		return []any{"final_position", message.GetReleaseCellReply().GetFinalPosition()}
	}
	return nil
}
