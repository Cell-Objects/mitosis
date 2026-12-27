package node

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"runtime/debug"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/actor"
	"github.com/Cell-Objects/mitosis-go/go/internal/alarm"
	"github.com/Cell-Objects/mitosis-go/go/internal/alarm/fleetclock"
	"github.com/Cell-Objects/mitosis-go/go/internal/cellhost"
	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/recording"
	"github.com/Cell-Objects/mitosis-go/go/internal/engine/conn"
	"github.com/Cell-Objects/mitosis-go/go/internal/engine/registry"
	"github.com/Cell-Objects/mitosis-go/go/internal/engine/wire"
	"github.com/Cell-Objects/mitosis-go/go/internal/enginecalls/docall"
	"github.com/Cell-Objects/mitosis-go/go/internal/enginecalls/hold"
	"github.com/Cell-Objects/mitosis-go/go/internal/enginehost"
	facetshost "github.com/Cell-Objects/mitosis-go/go/internal/facets/host"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/actorport"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/bucket"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/peerauth"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/place"
	"github.com/Cell-Objects/mitosis-go/go/internal/ingress/cellcall"
	"github.com/Cell-Objects/mitosis-go/go/internal/line"
	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
	"github.com/Cell-Objects/mitosis-go/go/internal/peertunnel"
	policyline "github.com/Cell-Objects/mitosis-go/go/internal/policy/line"
	policyoutcome "github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/parts"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/pressure"
	"github.com/Cell-Objects/mitosis-go/go/internal/services/wake"
	tcphost "github.com/Cell-Objects/mitosis-go/go/internal/tcp/host"
	"github.com/Cell-Objects/mitosis-go/go/internal/trace"
	wshost "github.com/Cell-Objects/mitosis-go/go/internal/websockets/host"
	wstunnel "github.com/Cell-Objects/mitosis-go/go/internal/websockets/tunnel"
)

type placed struct {
	node    *conn.Node
	id      string
	replica *replicated
	log     *slog.Logger
}

type cellsConfig struct {
	Parts        *connections `required:"the list this node reports its parts on"`
	Slots        *appSlots    `required:"the node's engines, each with its own replication"`
	MainDir      string
	Log          *slog.Logger
	Node         string
	Region, Addr string
	Root         string
	State        string
	Engine       func() (*enginehost.Instance, error)                                      `required:"gives the load sample the engine's own figures"`
	Place        func(ctx context.Context, cell string) (placed, error)                    `required:"picks the engine a cell starts on"`
	MayRun       func(cell string, engine *conn.Node, app string, generation uint64) error `required:"keeps an object from the code of a script that did not make it"`
	Getenv       func(string) (string, bool)                                               `required:"the settings"`
	Lines        policyline.Rules
	Halt         func(code int32, reason string) `required:"ends a node that lost its lease"`
	RequestID    func() peertunnel.RequestID     `required:"names a call between nodes"`
	Clock        *fleetclock.Shared              `required:"the fleet's time: when an alarm has come, and the application's Date.now()"`
	Machine      string
	Store        *bucket.Store          `required:"the bucket every save goes to"`
	PeerKey      *peerauth.Key          `required:"the fleet's secret: without it no log of a dead node is recovered and no node is reached"`
	Authorize    func(http.Header) bool `required:"adds the operator token to a call to another node"`
	LeaseStore   *bucket.Store          `required:"writes the lease, behind no other traffic"`
	ReplicaStore *bucket.Store          `required:"carries the saves, beside all other traffic"`
	DataRoot     string
	Fleet        bool
	PlaceDir     *place.Dir `required:"records the run before anything of it is in the bucket"`
}

type cells struct {
	slots        *appSlots
	toldMu       sync.Mutex
	told         map[*enginehost.Instance]time.Time
	node         string
	settings     settings
	outboundPins uint
	visitors     pressure.Visitors
	unfinished   *line.Unfinished
	unread       *line.Unfinished
	alarmLedger  *actor.AlarmLedger
	leaseTTLMs   uint64
	names        place.Names
	addr         string
	stamps       *place.Stamps
	sampler      *sampler

	log     *slog.Logger
	host    *cellhost.Host
	handle  *actor.Handle
	calls   *cellcall.Dispatcher
	env     *actor.SystemEnv
	alarms  *alarms
	fleet   *fleet
	peers   *peering
	router  *router
	sockets *wshost.Host
	tcp     *tcphost.Table
	splices *wstunnel.Splices
	parking *wstunnel.Parking
	doCalls func() int
	gating  func() int
	gate    hold.Gate

	stop    func()
	start   func()
	nodeLog *nodeLog

	probe *prober

	nextHeap atomic.Uint64
}

func newCells(config cellsConfig) (*cells, error) {
	if err := parts.Check(config); err != nil {
		return nil, err
	}
	to := config.Parts
	if err := os.MkdirAll(config.Root, 0o700); err != nil {
		return nil, err
	}
	if inside, err := filepath.Rel(filepath.Dir(config.Root), config.State); config.State == "" || err == nil && filepath.IsLocal(inside) {
		return nil, fmt.Errorf("the node's state directory %q must be set, and outside the engine's directory %q", config.State, filepath.Dir(config.Root))
	}
	c := &cells{log: config.Log, env: actor.NewEnv(), slots: config.Slots}
	c.env.SetWall(func() uint64 { return uint64(max(config.Clock.Now().UnixMilli(), 0)) })
	durable, err := newReplicated(to, c.slots.engines[0].log, config.Store, config.ReplicaStore, config.Root, config.Getenv)
	if err != nil {
		return nil, err
	}
	c.slots.engines[0].replica = durable
	for _, slot := range c.slots.engines[1:] {
		root := filepath.Join(slot.dir(config.MainDir), "cells")
		if err := os.MkdirAll(root, 0o700); err != nil {
			return nil, err
		}
		if slot.replica, err = newReplicatedWithLedger(to, slot.log, config.Store, config.ReplicaStore, root, config.Getenv, durable.ledger, durable.turns); err != nil {
			return nil, err
		}
	}
	var replica actor.Replica = replicaPort{durable.port, durable.attached, durable}
	if c.slots.dedicated() {
		replica = dedicatedReplicas{c.slots}
	}

	if c.settings, err = readSettings(config.Getenv, availableParallelism()); err != nil {
		return nil, err
	}
	c.outboundPins = outboundPins(c.settings, fdLimit())
	limits := actor.Limits{
		MaxResident: c.settings.maxResident, MaxActivations: c.settings.activations, MaxReleases: c.settings.releases,
		OutboundPins: c.outboundPins,
	}
	settings, err := actor.SettingsFromEnv(config.Getenv, limits, peerauth.ProtocolVersion, actor.MachineMemory(os.DirFS("/")), false)
	if err != nil {
		return nil, err
	}
	warnCeilingAboveCap(config.Log, settings.Config.Pressure)
	c.visitors = c.settings.visitors(settings.Config.Pressure.HighBytes, fdLimit())
	c.unfinished = line.NewUnfinished("bytes of bodies and messages", c.visitors.UnfinishedBytes, config.Lines.Visitor.GivesWay, config.Log)
	c.unread = line.NewUnfinished("bytes of messages for clients that do not read", c.visitors.UnreadBytes, config.Lines.Visitor.GivesWay, config.Log)
	c.slots.boundUploads(c.visitors.Uploads, config.Lines.Visitor.GivesWay)
	if c.probe, err = newProber(rand.Reader); err != nil {
		return nil, err
	}
	generation := c.probe.publicKey()
	run, err := beginRun(config.PlaceDir, generation)
	if err != nil {
		return nil, err
	}
	c.stamps = place.NewStamps(run)

	records := config.Store
	c.node, c.leaseTTLMs = config.Node, settings.LeaseTTLMs
	c.fleet = newFleet(to, config.Log, records, config.LeaseStore, config.Node, generation, c.env, settings.LeaseTTLMs, c.settings,
		followerEligible(config.Getenv), config.Machine, config.PlaceDir, c.stamps)
	for _, slot := range c.slots.engines {
		slot.replica.mu.Lock()
		slot.replica.owns = ownsIn(c.fleet.owners, c.node)
		slot.replica.mu.Unlock()
	}
	tickMs, lookMaxMs, err := alarmLook(config.Getenv, c.settings.alarms)
	if err != nil {
		return nil, err
	}
	c.settings.alarms.lookMaxMs = lookMaxMs
	c.alarms = newAlarms(to, c, config, records, generation, tickMs, c.settings.alarms, c.settings.maxResident == 0, settings.LeaseTTLMs)

	c.gate, c.gating = hold.Counted(gate{c})
	c.parking = &wstunnel.Parking{}
	c.host = cellhost.New(connect(to, cellhost.Options{
		Parking:   c.parking,
		Announced: func(id uint64, cell string) (hibernatable, ok bool) { return c.sockets.Announced(id, cell) },
		Log:       config.Log,
		Resolve:   c.resolve(config.Place),
		MayRun:    config.MayRun,
		Reporter:  reporter{c},
		Saved:     func(cell string, epoch, position uint64) { c.handle.Saved(cell, epoch, position) },
		Notes:     c.alarms.notes,
		Gate:      c.gate.DispatchGate,
		Prove: func(ctx context.Context, cell string, epoch, position uint64) (uint64, error) {
			proven, _, err := replica.AwaitDurable(ctx, cell, epoch, position)
			return proven, err
		},
	}))
	c.sockets, c.splices = newSockets(to, c, config.Log, config.Lines.Visitor.Socket)
	c.tcp = newTCP(to, c)
	c.sampler = newSampler(config.Log, config.Engine, c.slots, c.env.WallMs)
	c.sampler.fleetClock = c.tellFleetClock
	c.router = &router{cells: c}
	if c.peers, err = newPeering(to, config.Log, *config.PeerKey, config.Node, config.Authorize, c.router, c.sockets, c.splices, config.Lines.Peer); err != nil {
		return nil, err
	}
	c.names, c.addr = place.Names{Place: config.PlaceDir.Place(), Run: run}, config.Addr
	c.peers.auth.SetNames(c.names)
	c.peers.auth.UseClock(c.env.WallMs)
	c.peers.server.AnswerClock(c.peers.auth, config.Machine, fleetclock.MachineTime)
	if c.nodeLog, err = newNodeLog(nodeLogConfig{
		Parts: to, Log: config.Log, Node: config.Node, Generation: generation, DataRoot: config.DataRoot, Fleet: config.Fleet,
		Durable: config.Store, Lease: c.fleet.lease, Nudge: nudger{c}, Peers: c.fleet.reader,
		Auth: c.peers.auth, Authorize: config.Authorize, Replicated: durable, Slots: c.slots, LeaseTTLMs: settings.LeaseTTLMs,
		Getenv: config.Getenv, Lines: config.Lines.Peer, Stamps: c.stamps, Env: c.env, Watch: c.fleet.watch, Former: config.PlaceDir.Former,
	}); err != nil {
		return nil, err
	}
	c.alarmLedger = actor.NewAlarmLedger(c.env, config.Log, c.settings.alarmSummaryMs)
	recorder := c.recordCore(config.Node, settings.Config)
	options := connect(to, actor.Options{
		Recorder:             recorder,
		DedicatedGenerations: c.slots.dedicated(),
		Node:                 config.Node, Region: config.Region, Config: settings.Config,
		Lease: core.NodeLeaseSpec{
			Addr: config.Addr, PeerProtocol: peerauth.ProtocolVersion, Generation: generation, TtlMs: settings.LeaseTTLMs,
		},
		OperationDeadlineMs: settings.OperationDeadlineMs, HandlerBudgetMs: settings.HandlerBudgetMs, LeaseTTLMs: settings.LeaseTTLMs,
		AlarmRunMs:           uint64(config.Lines.Waits.AlarmRun.Milliseconds()),
		BucketCeilingMs:      uint64(config.Lines.Bucket.Ceiling.Milliseconds()),
		AlarmDeathPauseMaxMs: c.settings.alarmDeathPauseMaxMs,
		FirstSample:          c.sampler.sample(context.Background()),
		Env:                  c.env, IDs: new(actor.Counter),
		Engine: engines{c}, Replica: replica, Alarms: c.host, Wake: c.alarms.wake(to), Sockets: transports{c.sockets.Sockets(), c.tcp},
		Ownership:   connect(to, actorport.Ownership{Owners: c.fleet.owners, Leases: c.fleet.lease, Capacity: c.fleet.reader}),
		NodeLease:   connect(to, actorport.NodeLease{Store: c.fleet.lease, MonoMs: c.env.MonoMs}),
		Load:        sheddingBoard{LoadBoard: connect(to, actorport.LoadBoard{Live: c.fleet.live}), sampler: c.sampler},
		LogRecovery: connect(to, actorport.LogRecovery{Recoverer: c.nodeLog.recoverer}),
		Peers:       c.peers.offers(),
		AlarmLedger: c.alarmLedger,
		Halt:        config.Halt, Log: config.Log,
	})
	runner, handle := actor.NewRunner(actor.New(options), 0)
	c.handle = handle
	handle.GuardStart()

	c.calls = &cellcall.Dispatcher{Options: connect(to, cellcall.Options{
		Router: c.router, RetryLimit: time.Duration(settings.OperationDeadlineMs) * time.Millisecond,
		RequestID: config.RequestID, Log: config.Log, Sockets: c.sockets, Remote: c.peers.client, Aborts: c.peers.aborts,
	})}
	hold.Register(c.host, c.gate, config.Log)
	c.doCalls = docall.Register(c.host, connect(to, docall.Options{Cells: c.calls, Scope: c.dedicatedScope, Gate: c.gate, Parking: c.parking, Log: config.Log}))
	facetshost.Register(c.host, c.facetsHost(to, time.Duration(settings.OperationDeadlineMs)*time.Millisecond))

	ctx, cancel := context.WithCancel(context.Background())
	var loop sync.WaitGroup
	c.start = sync.OnceFunc(func() {
		loop.Go(func() {
			defer func() {
				if r := recover(); r != nil {
					config.Halt(3, fmt.Sprintf("the core actor panicked: %v\n%s", r, debug.Stack()))
				}
			}()
			runner.Run(ctx)
		})
	})
	c.stop = sync.OnceFunc(func() {
		cancel()
		loop.Wait()
		if recorder != nil {
			recorder.Close()
		}
		c.env.Wait()
	})
	return c, nil
}

func (c *cells) recordCore(node string, config core.Config) *recording.Recorder {
	if c.settings.recordingDir == "" {
		return nil
	}
	recorder, err := recording.Start(recording.Options{
		Dir: c.settings.recordingDir, MaxBytes: c.settings.recordingMaxBytes,
		Node: node, Config: config, Dedicated: c.slots.dedicated(), Log: c.log,
	})
	if err != nil {
		c.log.Warn("the core is not recorded", "event", "core_recording_refused", logline.Error(err))
		return nil
	}
	return recorder
}

func (c *cells) resolve(place func(ctx context.Context, cell string) (placed, error)) func(context.Context, string, uint64) (cellhost.Opening, error) {
	return func(ctx context.Context, cell string, epoch uint64) (opening cellhost.Opening, err error) {
		at, err := place(ctx, cell)
		if err != nil {
			return opening, err
		}
		if at.replica == nil {
			return opening, fmt.Errorf("engine %s has no replication", at.id)
		}
		stored, err := at.replica.port.Storage(cell, epoch)
		if err != nil {
			return opening, err
		}
		var app string
		var heap func(uint64) core.HeapId
		if c.slots.dedicated() {
			slot, err := c.slots.forCell(cell)
			if err != nil {
				return opening, err
			}
			instance, err := slot.process.Current()
			table := slot.heaps.Load()
			if err != nil || instance.Node != at.node || table == nil || table.engine != at.id {
				return opening, errors.New("engine changed during activation")
			}
			app, heap = slot.id, table.lookup
		}
		return cellhost.Opening{App: app, Node: at.node, Engine: at.id, Heap: heap, Storage: cellhost.Storage{
			Path: stored.Path, VFS: stored.VFS, Unreplicated: stored.Unreplicated, ReplicatedWake: true,
		}}, nil
	}
}

type nudger struct{ c *cells }

func (n nudger) TryTell(message actor.Message) bool { return n.c.handle.TryTell(message) }

func (c *cells) close() {
	c.alarms.close()
	c.peers.close()
	c.stop()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	for _, s := range c.slots.engines {
		s.replica.close(ctx)
	}
	cancel()
	ctx, cancel = context.WithTimeout(context.Background(), 5*time.Second)
	if err := c.fleet.lease.Release(ctx); err != nil {
		c.log.Warn("the node lease was not released; a restart under this name waits for it to expire", "event", "node_lease_release_failed", logline.Error(err))
	}
	cancel()
	c.fleet.close()
	c.tcp.Close()
	c.parking.Close()
	c.sockets.Close()
	c.host.Close()
}

func (c *cells) serving() { c.alarms.start() }

func (c *cells) tellFleetClock(ctx context.Context, instance *enginehost.Instance) {
	if !c.alarms.clock.HasTime() {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, engineCallWait)
	defer cancel()
	now := c.alarms.clock.Now()
	nowMs, stopwatch := float64(now.UnixMicro())/1000, alarm.BoottimeMs(alarm.StopwatchMs())

	c.toldMu.Lock()
	ahead := c.told[instance].Sub(now)
	c.toldMu.Unlock()
	var err error
	if ahead > fleetclock.StandStillAtMost {
		err = instance.SetFleetClock(ctx, &wire.SetFleetClock{EarliestMs: nowMs, LatestMs: nowMs})
	}
	if err == nil {
		err = instance.SetFleetClock(ctx, &wire.SetFleetClock{
			EarliestMs: nowMs, EarliestAtBoottimeMs: stopwatch, LatestMs: nowMs, LatestAtBoottimeMs: stopwatch,
		})
	}
	if err != nil {
		if trace.Node.On() {
			trace.Node.Event(ctx, "node.fleet_clock_unsent", trace.Err(err))
		}
	}
	c.toldMu.Lock()
	defer c.toldMu.Unlock()
	for told := range c.told {
		select {
		case <-told.Dead():
			delete(c.told, told)
		default:
		}
	}
	if c.told == nil {
		c.told = make(map[*enginehost.Instance]time.Time)
	}
	c.told[instance] = now
}

func (c *cells) tellFleetClockFirst(ctx context.Context, cell string) {
	if c.slots == nil {
		return
	}
	slot, err := c.slots.forCell(cell)
	if err != nil || slot.process == nil {
		return
	}
	if instance, err := slot.process.Current(); err == nil {
		c.tellFleetClock(ctx, instance)
	}
}

func (c *cells) route(ctx context.Context, at placed, message *wire.FromEngine) {
	if at.replica != nil && at.replica.handle(ctx, at.id, message) {
		return
	}
	c.host.Handle(ctx, at.node, at.log, message)
}

func (c *cells) serve(ctx context.Context, at placed, request *conn.Request[*wire.FromEngine]) func() {
	if at.replica != nil {
		if work := at.replica.serve(ctx, at.id, request); work != nil {
			return work
		}
	}
	return c.host.Serve(ctx, at.node, at.log, request)
}

func (c *cells) invalid(at placed, message *wire.FromEngine, why *conn.Refusal) {
	kind := registry.FromEngine[registry.KindOf(message)]
	if kind.Class != registry.Event {
		return
	}
	switch kind.Invalid {
	case registry.SettleCapture:
		if at.replica != nil {
			if capture := at.replica.capturing(at.id); capture != nil {
				capture.InvalidDone(message.GetCell(), message.GetEpoch(), why)
			}
		}
	case registry.FailAnswer:
		c.host.InvalidArm(at.node, message, why)
	case registry.CloseSockets:
		c.sockets.InvalidOut(at.node, message, why)
	case registry.EndRequest:
	case registry.Drop, registry.Lost:
	}
}

func (c *cells) lost(at placed, cause error) {
	if cells, requests := c.host.Lost(at.node, cause); cells+requests > 0 {
		at.log.Warn("an engine is gone; its cells are dropped without a release", "event", "cellhost_engine_lost",
			"cells", cells, "worker_requests", requests, "cause", cause)
	}
	if closed, kept := c.sockets.Lost(at.node); closed+kept > 0 {
		at.log.Warn("an engine with WebSockets is gone", "event", "wshost_engine_lost", "closed", closed, "kept", kept, "cause", cause)
	}
	if err := c.handle.Tell(engineLost(at.id, cause)); err != nil {
		at.log.Error("the actor did not take the loss of an engine", "event", "engine_lost_unposted", "engine", at.id, logline.Error(err))
	}
}

func engineLost(engine string, cause error) actor.Message {
	return actor.MsgEngineLost{Engine: engine, Reason: cause.Error()}
}

type reporter struct{ c *cells }

func (r reporter) ReportAlarm(cell string, under func(report func(alarm wake.AlarmSnapshot, covered bool))) error {
	return r.c.handle.ReportAlarm(cell, under)
}

type gate struct{ c *cells }

func (g gate) DispatchGate(ctx context.Context, cell string, ticket actor.GateTicket) error {
	if err := g.c.handle.DispatchGate(ctx, cell, ticket); err != nil {
		return err
	}
	return g.c.host.AlarmGate(ctx, cell)
}

type engines struct{ c *cells }

var _ actor.Engine = engines{}

func (e engines) Start(ctx context.Context, cell string, epoch uint64, fresh bool) (actor.Placement, error) {
	placed, err := e.c.host.Start(ctx, cell, epoch, fresh)
	e.c.alarms.started(cell, err)
	return placed, err
}

func (e engines) Publish(ctx context.Context, cell string, epoch uint64) error {
	if err := e.c.sockets.Adopt(ctx, cell, epoch); err != nil {
		e.c.log.Warn("the WebSockets of a cell were not given to its engine", "cell", cell, logline.Error(err))
	}
	return e.c.host.Publish(ctx, cell, epoch)
}

func (e engines) SwapOut(ctx context.Context, cell string, epoch uint64) error {
	return e.c.host.SwapOut(ctx, cell, epoch)
}

func (e engines) Stop(ctx context.Context, cell string, epoch uint64, mode actor.StopMode) (option.Opt[uint64], error) {
	return e.c.host.Stop(ctx, cell, epoch, mode)
}

var errRingHeld = fmt.Errorf("the alarm's time has not come by the fleet clock: %w", actor.ErrReported)

func ringOrDefer(ctx context.Context, clock *fleetclock.Shared, atMs int64) error {
	if clock.AlarmDue(time.UnixMilli(atMs)) {
		return nil
	}
	if trace.Alarm.On() {
		trace.Alarm.Event(ctx, "alarm.ring.held", slog.Int64("at_ms", atMs))
	}
	return errRingHeld
}

func (e engines) FireAlarm(ctx context.Context, op core.OpId, cell string, epoch uint64, scheduledMs int64) (core.AlarmFinishedOutcome, error) {
	if err := ringOrDefer(ctx, e.c.alarms.clock, scheduledMs); err != nil {
		return core.AlarmFinishedOutcome{}, err
	}
	e.c.tellFleetClockFirst(ctx, cell)
	outcome, err := e.c.host.FireAlarmAfter(ctx, op, cell, epoch, scheduledMs, e.c.countedDeaths(cell))
	return outcome, alarmAnswer(err)
}

func (c *cells) countedDeaths(cell string) uint32 {
	deaths := c.alarmLedger.EngineDeaths(cell)
	if deaths == 0 || c.slots == nil {
		return deaths
	}
	if slot, err := c.slots.forCell(cell); err == nil && (slot.class == enginehost.Dedicated || slot.class == enginehost.Quarantine) {
		return deaths
	}
	return 0
}

func (e engines) StopComes(cell string) { e.c.host.StopComes(cell) }

func (e engines) AbortAlarm(cell string, op core.OpId, reason actor.CancelReason) {
	e.c.host.AbortAlarm(cell, op, reason)
}

func (e engines) AbortRequest(id actor.ClientRequestID, reason actor.CancelReason) {
	e.c.host.AbortRequest(id, reason)
}

type router struct {
	cells *cells
}

func dispatch[T any](ctx context.Context, r *router, about actor.Call, handler func(context.Context) (actor.Answer[T], error)) (actor.Answer[T], *cellcall.Route, error) {
	answer, route, err := outcome[T](actor.Dispatch(ctx, r.cells.handle, about, nil, handler))
	return answer, route, err
}

var _ cellcall.Router = (*router)(nil)

func running(ctx context.Context) (context.Context, func()) {
	derived, cancel := context.WithCancelCause(context.WithoutCancel(ctx))
	follow := context.AfterFunc(ctx, func() {
		switch cause := context.Cause(ctx); {
		case errors.Is(cause, cellcall.ErrAborted):
			cancel(actor.ErrCallerAborted)
		case errors.Is(cause, cellcall.ErrShutdown):
			cancel(actor.StopError{Reason: actor.CancelStopping})
		default:
			cancel(cause)
		}
	})
	return derived, func() { follow(); cancel(nil) }
}

func outcome[T any](result actor.CallOutcome) (answer actor.Answer[T], route *cellcall.Route, err error) {
	switch result := result.(type) {
	case actor.CallLocal[T]:
		return result.Answer, nil, cellError(result.Err)
	case actor.CallRemote:
		return answer, &cellcall.Route{
			Node: string(result.Route.Node), Addr: result.Route.Addr, Epoch: uint64(result.Route.Epoch), Protocol: result.Route.PeerProtocol,
		}, nil
	case actor.CallUnstarted:
		return answer, nil, result.Err
	case actor.CallRefused:
		return answer, nil, cellError(result.Err)
	case actor.CallRefusedSocket:
		return answer, nil, &refusedSocket{err: cellError(result.Err), socket: result.Socket}
	}
	return answer, nil, fmt.Errorf("unknown outcome %T", result)
}

func cellError(err error) error {
	var gate actor.GateError
	var route actor.RouteError
	var peer *conn.PeerError
	switch {
	case err == nil:
		return nil
	case errors.As(err, new(actor.NotRunError)):
		return cellcall.ErrNotRun
	case errors.As(err, &gate):
		verdict := gate.Verdict.Error()
		if errors.As(gate.Verdict, &route) {
			verdict = route.Kind.String()
		}
		return &cellcall.GateError{Verdict: verdict, Handler: gate.Handler}
	case errors.As(err, &route):
		return &cellcall.RouteError{Reason: route.Kind.String()}
	case errors.As(err, &peer) && peer.Kind == wire.ErrorKind_ERROR_KIND_CELL_OVERLOADED:
		return cellcall.ErrOverloaded
	}
	return err
}

func (r *router) call(call *cellcall.Call) (actor.Call, cellhost.Origin) {
	origin, _ := call.Origin.(cellhost.Origin)
	upgrade := false
	for _, value := range call.Header["Upgrade"] {
		upgrade = upgrade || strings.EqualFold(value, "websocket")
	}
	return actor.Call{
		Cell: call.Scope, Client: actor.ClientRequestID(r.cells.host.NextRequest()),
		DeliverAbort: origin.DeliverAbort, Upgrade: upgrade, Origin: "local", Capacity: call.CapacityHandoff,
	}, origin
}

func (r *router) Fetch(ctx context.Context, call *cellcall.Call) (*cellcall.Response, *cellcall.Route, error) {
	c := r.cells
	about, origin := r.call(call)
	left := func() {}
	if call.Forwarded {
		ctx, left = r.arrived(ctx, call.Scope, call.RequestID)
	}
	derived, over := running(ctx)
	done := func() { over(); left() }
	var upgraded net.Conn
	answer, route, err := dispatch(derived, r, about, func(ctx context.Context) (actor.Answer[*cellhost.Response], error) {
		answer, err := c.host.Fetch(cellhost.WithVisitor(ctx, call.Visitor), &cellhost.Fetch{
			Cell: call.Scope, Client: about.Client, Name: call.Name, Method: call.Method, URL: call.URL, Header: call.Header,
			Body: call.Body.Bytes, BodyStream: call.Body.Stream, BodyLength: call.Body.Length, Origin: origin,
		})
		if answer.Value != nil {
			upgraded = answer.Value.Upgraded
		}
		return answer, err
	})
	upgraded, err = passedOn(upgraded, err, route != nil, about.Upgrade)
	if refused := (*refusedSocket)(nil); errors.As(err, &refused) {
		c.sockets.Reject(ctx, *accepted(refused.socket), refused.Error())
		err = refused.err
	}
	if errors.Is(err, cellcall.ErrOverloaded) {
		done()
		return cellcall.RequestLimitReached(), nil, nil
	}
	if err != nil || route != nil {
		done()
		return nil, route, err
	}
	if socket, ok := answer.Socket.Get(); ok {
		if answer.Body != nil {
			answer.Body.Close(actor.CancelStopping)
		}
		done()
		return &cellcall.Response{Status: answer.Value.Status, Header: answer.Value.Header, WebSocket: accepted(socket)}, nil, nil
	}
	if upgraded != nil {
		if answer.Body != nil {
			answer.Body.Close(actor.CancelStopping)
		}
		done()
		return &cellcall.Response{Status: answer.Value.Status, Header: answer.Value.Header, Upgraded: upgraded}, nil, nil
	}
	response := &cellcall.Response{Status: answer.Value.Status, Header: answer.Value.Header, Body: peertunnel.Body{Bytes: answer.Value.Body}}
	if answer.Body == nil {
		done()
		return response, nil, nil
	}
	response.Body = peertunnel.Body{Stream: &cellBody{call: ctx, ctx: derived, body: answer.Body, done: done}, Length: -1}
	return response, nil, nil
}

func passedOn(upgraded net.Conn, err error, routed, upgrade bool) (net.Conn, error) {
	if upgraded == nil || err == nil && !routed && upgrade {
		return upgraded, err
	}
	_ = upgraded.Close()
	if err == nil && !routed {
		err = actor.ErrSocketWithoutUpgrade
	}
	return nil, err
}

func (r *router) RPC(ctx context.Context, call *peertunnel.RPC) (peertunnel.Body, *cellcall.Route, error) {
	c := r.cells
	origin, _ := call.Origin.(cellhost.Origin)
	about := actor.Call{Cell: call.Scope, Client: actor.ClientRequestID(c.host.NextRequest()), Origin: "local"}
	derived, done := running(ctx)
	answer, route, err := dispatch(derived, r, about, func(ctx context.Context) (actor.Answer[cellhost.RPCResult], error) {
		return c.host.RPC(cellhost.WithVisitor(ctx, call.Visitor), &cellhost.RPC{
			Cell: call.Scope, Client: about.Client, Name: call.Name, Method: call.Method, Args: call.Args,
			ArgsStream: call.ArgsStream, ArgsLength: call.ArgsLength, JSON: call.JSON, Origin: origin,
		})
	})
	if err != nil || route != nil || answer.Body == nil {
		done()
		return peertunnel.Body{Bytes: answer.Value.Value}, route, err
	}
	return peertunnel.Body{Stream: &cellBody{call: ctx, ctx: derived, body: answer.Body, done: done}, Length: answer.Value.Length}, nil, nil
}

func (r *router) Forget(ctx context.Context, scope string, route cellcall.Route) {
	r.cells.handle.InvalidateRemote(ctx, scope, route.Node, route.Epoch)
}

type cellBody struct {
	call context.Context
	ctx  context.Context
	body actor.BodyStream
	done func()
	rest []byte
	once sync.Once
}

func (b *cellBody) Read(p []byte) (int, error) {
	for len(b.rest) == 0 {
		chunk, err := b.body.Next(b.ctx)
		if err != nil {
			if policyoutcome.Ended(err) {
				b.once.Do(b.done)
			}
			return 0, err
		}
		b.rest = chunk
	}
	n := copy(p, b.rest)
	b.rest = b.rest[n:]
	return n, nil
}

func (b *cellBody) Close() error {
	reason := actor.CancelDisconnected
	switch cause := context.Cause(b.call); {
	case errors.Is(cause, cellcall.ErrAborted):
		reason = actor.CancelAborted
	case errors.Is(cause, cellcall.ErrShutdown):
		reason = actor.CancelStopping
	}
	b.body.Close(reason)
	b.once.Do(b.done)
	return nil
}

func warnCeilingAboveCap(log *slog.Logger, limits pressure.PressureConfig) {
	if !limits.CeilingAboveCap() {
		return
	}
	high, _ := limits.HighBytes.Get()
	hard, _ := limits.RssHardBytes.Get()
	log.LogAttrs(context.Background(), slog.LevelWarn,
		"CELLOBJECTS_MAX_RSS_MB is at or above the absolute cap, so the node decides on its complete cgroup charge or RSS fallback",
		logline.Target("cellobjects::machine"), slog.Uint64("high_bytes", high), slog.Uint64("rss_hard_bytes", hard))
}
