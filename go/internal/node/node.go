package node

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/actor"
	"github.com/Cell-Objects/mitosis-go/go/internal/alarm/fleetclock"
	"github.com/Cell-Objects/mitosis-go/go/internal/cellhost"
	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/egress/dial"
	"github.com/Cell-Objects/mitosis-go/go/internal/engine/conn"
	"github.com/Cell-Objects/mitosis-go/go/internal/engine/wire"
	"github.com/Cell-Objects/mitosis-go/go/internal/enginehost"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/bucket"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/peerauth"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/place"
	"github.com/Cell-Objects/mitosis-go/go/internal/ingress"
	"github.com/Cell-Objects/mitosis-go/go/internal/ingress/assets"
	"github.com/Cell-Objects/mitosis-go/go/internal/ingress/optoken"
	"github.com/Cell-Objects/mitosis-go/go/internal/ingress/requesturl"
	"github.com/Cell-Objects/mitosis-go/go/internal/ingress/shutdown"
	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
	"github.com/Cell-Objects/mitosis-go/go/internal/peertunnel"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/config"
	policyline "github.com/Cell-Objects/mitosis-go/go/internal/policy/line"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/parts"
	"github.com/Cell-Objects/mitosis-go/go/internal/r2"
	"github.com/Cell-Objects/mitosis-go/go/internal/testhooks"
	"github.com/Cell-Objects/mitosis-go/go/internal/trace"
)

const (
	engineID    = "main"
	pointerWait = 2 * time.Second
)

type Config struct {
	DedicatedApps   []DedicatedApp `optional:"one app: the node serves the deployment Bucket names, on one engine"`
	ServesCustomers bool
	Log             *slog.Logger
	Bucket          Bucket `required:"the deployments"`
	Name, Region    string
	Engine          enginehost.Spec
	EngineOutput    func(engine, line string)                                     `optional:"the engine's lines go to the node's log"`
	Console         func(level wire.ConsoleLevel, text string, emittedAtMS int64) `optional:"the lines a Worker prints are dropped"`
	EngineTiming    enginehost.Timing
	Public          net.Listener `required:"the clients' listener"`
	Internal        net.Listener `required:"the other nodes' and the operator's listener"`
	Advertise       string
	Announce        io.Writer `required:"takes the line that says the node listens"`
	OperatorToken   string
	TrustForwarded  bool
	ParsesAsURL     func(url string) bool `required:"judges an address by the web's rules"`
	PollInterval    time.Duration
	StopBudget      time.Duration
	Exit            func(code int) `optional:"os.Exit"`
	LogDropped      func() uint64  `optional:"/state does not say how many log lines were dropped"`
	MaxBody         int64
	StateDir        string
	Machine         string                      `required:"says whose clock this node reads: two nodes on one machine are one vote"`
	ClockVoters     int                         `required:"says how many machines vote on the time"`
	Durable         *bucket.Store               `required:"the bucket every save goes to"`
	LeaseStore      *bucket.Store               `required:"writes the lease, behind no other traffic"`
	ReplicaStore    *bucket.Store               `required:"carries the saves, beside all other traffic"`
	PeerKey         *peerauth.Key               `required:"the fleet's secret: without it no log of a dead node is recovered and no node is reached"`
	Getenv          func(string) (string, bool) `optional:"the process's environment"`
	TraceEngine     bool
	Egress          dial.Policy `required:"says where a Worker's fetch() may go"`
	Lines           policyline.Rules
	Settings        []config.Set
	DataRoot        string
	Place           *place.Dir `required:"names the disk this node's fragments are on, so that no other disk answers for it"`
	Stderr          io.Writer  `optional:"the process's own"`
}

type Node struct {
	parts  *connections
	config Config
	log    *slog.Logger
	host   *enginehost.Host
	appSlot
	slots  *appSlots
	server *ingress.Server
	cells  *cells

	buckets  *r2.Store
	outbound *egress

	busy busy

	stopping   chan struct{}
	stopOnce   sync.Once
	preserve   atomic.Bool
	cpuLimitMs uint64
	cpuLimits  cpuLimits
	fleetReady atomic.Bool

	cronCall    func(ctx context.Context, cell, url string) error
	cronMu      sync.Mutex
	cronCell    string
	cronArming  string
	cronArmDone chan struct{}
	cronRearm   atomic.Bool
}

func Run(ctx context.Context, config Config) (err error) {
	defer parts.Refuse(&err)
	config = withDefaults(config)
	to := newConnections(config.Getenv)
	config = connect(to, config)
	if config.DataRoot == "" {
		config.DataRoot = filepath.Dir(config.StateDir)
	}
	if config.Lines == (policyline.Rules{}) {
		if config.Lines, err = policyline.Read(config.Getenv); err != nil {
			return err
		}
	}
	n := &Node{parts: to, config: config, log: config.Log, host: enginehost.New(), stopping: make(chan struct{})}
	n.cronCall = n.callCron
	var deadline *time.Timer
	defer func() {
		if deadline != nil {
			deadline.Stop()
		}
	}()
	defer n.host.Close()
	defer func() { _ = config.Public.Close() }()
	defer func() { _ = config.Internal.Close() }()

	if n.cpuLimitMs, err = cpuLimitMs(config.Getenv); err != nil {
		return err
	}
	if n.slots, err = configuredSlots(config, &n.appSlot); err != nil {
		return err
	}
	for _, slot := range n.slots.ordered {
		files := connect(to, assets.StoreOptions{Root: filepath.Join(config.DataRoot, "static", slot.id), Source: slot.bucket})
		if slot.files, err = assets.NewStore(files); err != nil {
			return err
		}
	}
	if err = shardCPULimit(n.slots, n.cpuLimitMs, config.Lines.Engine); err != nil {
		return err
	}
	if !n.slots.dedicated() {
		if n.deployed, err = n.awaitDeployment(ctx); err != nil {
			return err
		}
	}

	requestID := func() peertunnel.RequestID {
		var id [16]byte
		_, _ = rand.Read(id[:])
		return peertunnel.RequestID{Hi: binary.BigEndian.Uint64(id[:8]), Lo: binary.BigEndian.Uint64(id[8:])}
	}
	operator := optoken.New(config.OperatorToken)
	fleet, err := Durability(config.Getenv)
	if err != nil {
		return err
	}
	if config.Stderr == nil {
		config.Stderr = os.Stderr
	}
	n.slots.ensure = n.ensureApp
	own, err := readSettings(config.Getenv, availableParallelism())
	if err != nil {
		return err
	}
	if err := settlePlace(ctx, config.Place, config.LeaseStore, config.Name, own.placeLeaseWait, config.Log); err != nil {
		return err
	}
	n.cells, err = newCells(cellsConfig{
		PlaceDir: config.Place,
		Parts:    to,
		Engine: func() (*enginehost.Instance, error) {
			if n.process == nil {
				return nil, errNoEngineYet
			}
			return n.process.Current()
		},
		DataRoot: config.DataRoot, Fleet: fleet,
		Log: config.Log, Node: config.Name, Region: config.Region, Addr: config.Advertise,
		Slots: n.slots, MainDir: config.Engine.DataDir,
		Root: filepath.Join(n.appSlot.dir(config.Engine.DataDir), "cells"), State: config.StateDir, Getenv: config.Getenv, Lines: config.Lines, RequestID: requestID,
		Store: config.Durable, PeerKey: config.PeerKey, Authorize: operator.Authorize, LeaseStore: config.LeaseStore, ReplicaStore: config.ReplicaStore,
		Clock: fleetclock.OfThisProcess(), Machine: config.Machine,
		Place: func(ctx context.Context, cell string) (placed, error) {
			slot, err := n.slots.forCell(cell)
			if err != nil {
				return placed{}, err
			}
			instance, err := slot.process.Current()
			if err != nil {
				return placed{}, err
			}
			return placed{node: instance.Node, id: instance.ID, replica: slot.replica}, nil
		},
		Halt: func(code int32, reason string) {
			n.log.Error("SELF-FENCE: the node fenced itself and exits", "event", "node_halted", "code", code, "reason", reason)
			if code == 0 {
				code = 3
			}
			config.Exit(int(code))
		},
	})
	if err != nil {
		return err
	}
	defer n.cells.close()
	defer n.cells.runClock(to, fleetclock.OfThisProcess(), config)()
	outbound, err := newEgress(n)
	if err != nil {
		return err
	}
	n.outbound = outbound
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		outbound.close(ctx)
	}()
	n.cells.host.HandleEvents(cellhost.KindGenerationDrained, func(_ context.Context, e *cellhost.Event) {
		id := e.Message.GetGenerationDrained().GetGeneration()
		n.log.Info("generation drained", "event", "generation_drained", "generation", id)
		slot := &n.appSlot
		if n.slots.dedicated() {
			idx := id >> 32
			if idx == 0 || idx > uint64(len(n.slots.ordered)) {
				return
			}
			slot = n.slots.ordered[idx-1]
			g := slot.current.Load()
			if g == nil || g.instance.Node != e.Node {
				return
			}
		}
		slot.surface.drained(id)
		if oldest := slot.surface.oldest(); oldest != 0 {
			n.buckets.KeepOpenedFrom(oldest)
		}
	}, cellhost.Unchecked{})

	if names := n.cells.host.Unserved(); len(names) > 0 {
		return fmt.Errorf("the node is wired wrong: the handlers of %s do not agree with the engine protocol's registry", strings.Join(names, ", "))
	}

	for _, slot := range n.slots.engines {
		spec := config.Engine
		spec.Class, spec.OOMScoreAdd = slot.class, own.engineOOMScoreAdd
		spec.ID, spec.Node, spec.Region, spec.DataDir = slot.name, config.Name, config.Region, slot.dir(config.Engine.DataDir)
		if slot.idle > 0 {
			entries, err := os.ReadDir(slot.replica.config.Watch)
			if err != nil {
				return err
			}
			spec.OnDemand = len(entries) == 0
		}
		if slot.process, err = n.host.Start(spec, n.engineOptions(config, slot)); err != nil {
			return err
		}
	}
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

	n.server = ingress.New(connect(to, ingress.Config{
		AppHealthy: n.appHealthy, PublicDeployment: n.publicDeployment, ReloadApp: n.reloadSelected,
		Deployment: n.deployment, Cells: n.cells.calls, Sockets: n.cells.sockets, Node: n, Verifier: n.cells.peers.auth,
		Aborts: n.cells.router, Tunnel: n.cells.peers.server, Splices: n.cells.splices,
		Operator:  operator,
		URLs:      connect(to, &requesturl.Builder{TrustForwarded: config.TrustForwarded, ParsesAsURL: config.ParsesAsURL}),
		RequestID: requestID,
		Log:       config.Log, MaxBody: config.MaxBody, NodeLog: n.cells.nodeLog.handler, Lines: config.Lines,
	}))
	loops, plan := n.makeFleetLoops(), n.stopPlan()
	to.report(n.log)
	n.server.ServeInternal(config.Internal)
	if err := n.cells.recoverPredecessor(ctx, config.Stderr); err != nil {
		return err
	}
	testhooks.Pause("boot.recovered", "", nil)
	n.cells.start()
	if err := gainAuthority(ctx, n.cells.handle.Healthy, bootAuthorityWait(n.cells.leaseTTLMs), n.cells.nodeLog.abandon,
		n.cells.fleet.lease.Blocked); err != nil {
		return err
	}
	n.cells.serving()
	n.server.ServePublic(config.Public)
	n.server.SetReady()
	announce(config.Announce, "cellobjects listening on %s (ownership=%s)\n", config.Public.Addr(), config.Durable.Scheme())
	announce(config.Announce, "cellobjects internal listening on %s (advertise=%s)\n", config.Internal.Addr(), config.Advertise)

	watching, stopWatching := context.WithCancel(context.Background())
	watched := make(chan struct{})
	go func() { defer close(watched); n.watch(watching) }()
	cronsArmed := make(chan struct{})
	go func() { defer close(cronsArmed); n.armCrons(watching) }()
	loopsDone := n.runFleetLoops(watching, operator, loops)
	broken := make(chan error, 1)
	if !n.slots.dedicated() {
		go func() {
			for {
				if _, err := n.process.Wait(watching); err != nil {
					broken <- err
					return
				}
				select {
				case <-watching.Done():
					return
				case <-time.After(time.Second):
				}
			}
		}()
	}

	var failure error
	select {
	case <-ctx.Done():
	case <-n.stopping:
	case failure = <-broken:
		if watching.Err() != nil || errors.Is(failure, enginehost.ErrClosed) {
			failure = nil
		}
	}
	code := 0
	if failure != nil {
		code = 1
	}
	deadline = time.AfterFunc(n.config.StopBudget, func() {
		n.log.Error("the stop outlasted its budget; the process exits", "event", "shutdown_deadline_exit",
			"budget_ms", n.config.StopBudget.Milliseconds())
		n.config.Exit(code)
	})
	stopWatching()
	<-watched
	<-cronsArmed
	loopsDone()
	n.stop(plan)
	return failure
}

func announce(out io.Writer, format string, args ...any) {
	if _, err := fmt.Fprintf(out, format, args...); err != nil && trace.Node.On() {
		trace.Node.Event(context.Background(), "node.announce_failed", slog.String("line", fmt.Sprintf(format, args...)), trace.Err(err))
	}
}

func withDefaults(config Config) Config {
	if config.PollInterval == 0 {
		config.PollInterval = 30 * time.Second
	}
	if config.StopBudget == 0 {
		config.StopBudget = DefaultStopBudget
	}
	if config.Exit == nil {
		config.Exit = os.Exit
	}
	if config.Getenv == nil {
		config.Getenv = os.LookupEnv
	}
	return config
}

const DefaultStopBudget = 40 * time.Second

var errNoEngineYet = errors.New("no engine was started yet")

func (n *Node) stopPlan() shutdown.Plan {
	return connect(n.parts, shutdown.Plan{
		Timing: shutdown.TimingOf(n.config.StopBudget),
		Front:  n.server, Cells: leaving{n.cells.handle, n.cells.alarms}, Log: n.log, Token: n.drainToken(),
		Calls: n.callsUnderWay, Sockets: n.cells.sockets.Hub().Len, Stderr: os.Stderr,
		Durability:  n.cells.nodeLog,
		AwaitFrames: n.cells.sockets.Hub().AwaitReleased,
	})
}

func (n *Node) stop(plan shutdown.Plan) {
	preserve := n.preserve.Load()
	n.log.Info("stopping", "event", "node_stopping", "preserve", preserve, "requests", n.server.InFlight(), "waiting", n.server.Waiting())
	plan.Preserve = preserve
	result := plan.Run()
	if !result.Drained {
		n.log.Warn("the node stops with cells it did not release", "event", "node_stopped_undrained")
	}
	n.host.Close()
}

func (n *Node) callsUnderWay() shutdown.Calls {
	return shutdown.Calls{
		Do: n.cells.doCalls(), Gate: n.cells.gating(),
		Service: n.outbound.services(), Asset: n.outbound.assets(), Queue: n.outbound.queues.Busy(),
	}
}

type leaving struct {
	handle *actor.Handle
	alarms *alarms
}

const wakerReleaseLimit = 5 * time.Second

func (l leaving) ReleaseAll() {
	l.alarms.startGiveUp(wakerReleaseLimit)
	_ = l.handle.Tell(actor.MsgReleaseAll{})
}
func (l leaving) BeginPreserve() { _ = l.handle.Tell(actor.MsgBeginPreserve{}) }

func (l leaving) Status(ctx context.Context) (shutdown.Status, bool) {
	status, err := l.handle.DrainStatus(ctx)
	return shutdown.Status{
		Occupied: uint64(status.Occupied), Activating: uint64(status.Activating), Quiescing: uint64(status.Quiescing),
		Evicting: uint64(status.Evicting), Releasing: uint64(status.Releasing), Adopting: uint64(status.Adopting),
		HandedOff: status.HandedOff,
	}, err == nil
}

func (l leaving) State(ctx context.Context) string {
	snapshot, err := l.handle.Snapshot(ctx)
	if err != nil {
		if ctx.Err() != nil {
			return `{"error":"process_deadline"}`
		}
		return `{"error":"actor_stopped"}`
	}
	state, err := json.Marshal(snapshot.State)
	if err != nil {
		return fmt.Sprintf(`{"error":%q}`, err.Error())
	}
	return string(state)
}

var ErrStoppedWaiting = errors.New("stopped while waiting for the first deployment")

func (n *Node) awaitDeployment(ctx context.Context) (*deployment, error) {
	waited := false
	for {
		pointer, err := readPointer(ctx, n.config.Bucket)
		if err == nil {
			if waited {
				n.log.Info("", "event", "initial_deployment_found")
			}
			loaded, err := n.loadDeployment(ctx, n.config.Bucket, pointer)
			if err != nil {
				return nil, err
			}
			return loaded, warm(ctx, &n.appSlot, loaded)
		}
		if !errors.Is(err, errNoDeployment) {
			return nil, err
		}
		if !waited {
			waited = true
			n.log.Info("no deployment yet; run `cellobjects deploy` and the node serves it without a restart",
				"event", "awaiting_initial_deployment")
		}
		select {
		case <-ctx.Done():
			return nil, fmt.Errorf("%w: %w", ErrStoppedWaiting, ctx.Err())
		case <-time.After(pointerWait):
		}
	}
}

func (n *Node) prepare(ctx context.Context, engine *engineSlot, instance *enginehost.Instance) (err error) {
	defer func() {
		if missing := (*parts.MissingError)(nil); errors.As(err, &missing) {
			err = &enginehost.PermanentError{Err: missing}
		}
	}()
	defer parts.Refuse(&err)
	at := placed{node: instance.Node, id: instance.ID, replica: engine.replica}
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
	outcome := ingress.Reload{Outcome: "failed", Version: app.deployed.version, Prefix: app.deployed.prefix, Error: logline.Chain(err)}
	n.log.Error("the deployment did not build on the new engine process; this app is refused and the others of the engine serve",
		"event", "deployment_adoption_failed", "app", app.id, "engine", instance.ID,
		"version", logline.Display(outcome.Version), "prefix", logline.Display(outcome.Prefix), logline.ErrorText(outcome.Error))
	app.failed = &outcome
	app.current.Store(nil)
}

func (n *Node) install(ctx context.Context, slot *appSlot, instance *enginehost.Instance, d *deployment) error {
	slot.lastID++
	if slot.index != 0 && slot.lastID > 0xffffffff {
		return errors.New("app generation counter exhausted")
	}
	id := slot.index<<32 | slot.lastID
	n.bindRemotes(d)
	previous := slot.current.Load()
	if previous != nil {
		slot.surface.replaced(previous.id, previous.version, previous.script, previous.instance == instance)
	}
	next := n.generationOf(slot, instance, id, d)
	slot.surface.hold(next)
	disarmed := slot.index == 0 && n.disarmRemovedCrons(ctx, d)
	var err error
	if slot.hostname != "" {
		err = testRefusedApp(n.config.Getenv, slot.id)
	}
	if err == nil {
		err = install(ctx, instance, id, d)
	}
	if err != nil {
		slot.surface.drop(next.id)
		if previous != nil {
			slot.surface.resumed(previous.id)
		}
		if disarmed {
			n.rearmCrons()
		}
		var refused *conn.PeerError
		if errors.As(err, &refused) {
			return &enginehost.PermanentError{Err: err}
		}
		return err
	}
	if slot.idle > 0 && slot.deployed == nil {
		slot.activeMu.Lock()
		slot.active = append(slot.active, slot)
		slot.activeMu.Unlock()
	}
	slot.deployed = d
	n.generationChanged(id, d)
	slot.current.Store(next)
	n.cells.sockets.Replaced(func(generation uint64) bool {
		return generation>>32 == id>>32 && generation != id
	}, n.cells.settings.deployMaxAge())
	n.buckets.KeepOpenedFrom(slot.surface.oldest())
	return nil
}

func (n *Node) generationOf(slot *appSlot, instance *enginehost.Instance, id uint64, d *deployment) *generation {
	return &generation{
		app:  slot.id,
		node: n, instance: instance, id: id, script: d.worker.ScriptName, version: d.version, prefix: d.prefix,
		class: d.defaultClass, worker: d.worker, uploadSilence: d.app.UploadSilence, assets: d.assets,
	}
}

func (n *Node) deployment() ingress.Deployment {
	if current := n.current.Load(); current != nil {
		return current
	}
	return nil
}

func orphaned(engine *conn.Node, m *wire.FromEngine) {
	if m.GetFetchWorkerReply().GetResponse().GetWebsocket().GetWorkerWsId() == 0 {
		return
	}
	abort := &wire.Abort{Target: &wire.Abort_TargetOp{TargetOp: m.GetOp()}, Reason: wire.AbortReason_ABORT_REASON_DISCONNECTED}
	_ = engine.Send(context.Background(), &wire.ToEngine{Msg: &wire.ToEngine_Abort{Abort: abort}})
}

func (n *Node) engineOptions(config Config, slot *engineSlot) enginehost.Options {
	return connect(n.parts, enginehost.Options{
		Log: config.Log, Timing: config.EngineTiming, Output: config.EngineOutput,
		Prepare: func(ctx context.Context, i *enginehost.Instance) error { return n.prepare(ctx, slot, i) },
		Handle:  func(ctx context.Context, i *enginehost.Instance, m *wire.FromEngine) { n.handle(ctx, slot, i, m) },
		Orphan:  func(instance *enginehost.Instance, m *wire.FromEngine) { orphaned(instance.Node, m) },
		Serve: func(ctx context.Context, instance *enginehost.Instance, request *conn.Request[*wire.FromEngine]) func() {
			return n.cells.serve(ctx, placed{node: instance.Node, id: instance.ID, replica: slot.replica}, request)
		},
		Ended: func(instance *enginehost.Instance, owner conn.Owner) { n.cells.host.Ended(instance.Node, owner) },
		Invalid: func(instance *enginehost.Instance, message *wire.FromEngine, why *conn.Refusal) {
			n.cells.invalid(placed{node: instance.Node, id: instance.ID, replica: slot.replica}, message, why)
		},
		Trace: n.trace(),
		Allowed: func(cell string) bool {
			if cell == "" {
				return true
			}
			return slot.replica.allowed(cell) || n.cells.host.Resident(cell) && n.slotOwns(slot, cell)
		},
		Lost: func(instance *enginehost.Instance, cause error) {
			n.cells.lost(placed{node: instance.Node, id: instance.ID, replica: slot.replica}, cause)
		},
	})
}

func (n *Node) handle(ctx context.Context, slot *engineSlot, instance *enginehost.Instance, message *wire.FromEngine) {
	if record := message.GetConsoleRecord(); record != nil {
		if n.config.Console != nil {
			n.config.Console(record.GetLevel(), record.GetText(), record.GetAtMs())
		}
		return
	}
	if hit := message.GetCpuLimitHit(); hit != nil {
		n.cpuLimitHit(hit)
		return
	}
	n.cells.route(ctx, placed{node: instance.Node, id: instance.ID, replica: slot.replica}, message)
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

func (n *Node) watch(ctx context.Context) {
	var watches sync.WaitGroup
	for _, engine := range n.slots.engines {
		if engine.idle > 0 {
			watches.Go(func() { n.watchIdle(ctx, engine) })
		}
		watches.Go(func() {
			poll := func() {
				for _, slot := range engine.loadedApps() {
					if ctx.Err() != nil {
						return
					}
					if engine.idle > 0 && slot.current.Load() == nil {
						continue
					}
					engine.admission.RLock()
					if engine.idle == 0 || slot.current.Load() != nil {
						n.reloadApp(ctx, false, slot)
						slot.tried.Store(true)
					}
					engine.admission.RUnlock()
				}
			}
			if n.slots.dedicated() {
				poll()
			}
			tick := time.NewTicker(n.config.PollInterval)
			defer tick.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-tick.C:
					poll()
				}
			}
		})
	}
	watches.Wait()
}

func (n *Node) reload(ctx context.Context, force bool) (outcome ingress.Reload) {
	return n.reloadApp(ctx, force, &n.appSlot)
}
func (n *Node) reloadApp(ctx context.Context, force bool, slot *appSlot) (outcome ingress.Reload) {
	slot.reloading.Lock()
	defer slot.reloading.Unlock()
	return n.reloadLocked(ctx, force, slot)
}

func (n *Node) ensureApp(ctx context.Context, slot *appSlot) error {
	slot.process.Wake()
	instance, err := slot.process.Wait(ctx)
	if err != nil {
		return err
	}
	if g := slot.current.Load(); g != nil && g.instance == instance {
		return nil
	}
	slot.reloading.Lock()
	defer slot.reloading.Unlock()
	if g := slot.current.Load(); g != nil && g.instance == instance {
		return nil
	}
	result := n.reloadLocked(ctx, false, slot)
	if result.Outcome == "failed" {
		return errors.New(result.Error)
	}
	return nil
}

func (n *Node) reloadLocked(ctx context.Context, force bool, slot *appSlot) (outcome ingress.Reload) {
	bucket := slot.bucket
	if bucket == nil {
		bucket = n.config.Bucket
	}
	began := time.Now()
	defer func() { traceReload(ctx, slot, force, began, outcome) }()
	pointer, err := readPointer(ctx, bucket)
	if err != nil {
		n.log.Warn("", "event", "deployment_pointer_unreadable", logline.Error(err))
		n.log.Error("deployment did not build; the current generation keeps serving", "event", "deployment_adoption_failed",
			"version", logline.Display(""), "prefix", logline.Display(""), logline.ErrorText(logline.Chain(err)))
		return ingress.Reload{Outcome: "failed", Error: logline.Chain(err)}
	}
	current := slot.current.Load()
	if !force {
		if current != nil && current.version == pointer.Version && current.prefix == pointer.Prefix {
			return ingress.Reload{Outcome: "unchanged", Generation: current.id, Version: current.version}
		}
		if failed := slot.failure(); failed != nil && failed.Version == pointer.Version && failed.Prefix == pointer.Prefix {
			return *failed
		}
	}
	fail := func(err error) ingress.Reload {
		outcome := ingress.Reload{Outcome: "failed", Version: pointer.Version, Prefix: pointer.Prefix, Error: logline.Chain(err)}
		if ctx.Err() != nil {
			return outcome
		}
		if temporary(err) {
			n.log.Warn("a deployment could not be read; the current generation keeps serving, and the next poll tries again",
				"event", "deployment_adoption_failed", "version", logline.Display(pointer.Version), "prefix", logline.Display(pointer.Prefix),
				logline.ErrorText(logline.Chain(err)))
			return outcome
		}
		slot.loading.Lock()
		defer slot.loading.Unlock()
		if slot.failed == nil || *slot.failed != outcome {
			n.log.Error("deployment did not build; the current generation keeps serving", "event", "deployment_adoption_failed",
				"version", logline.Display(pointer.Version), "prefix", logline.Display(pointer.Prefix), logline.ErrorText(logline.Chain(err)))
		}
		slot.failed = &outcome
		return outcome
	}
	loaded, err := n.loadDeployment(ctx, bucket, pointer)
	if err != nil {
		return fail(err)
	}
	if err := slot.configure(loaded); err != nil {
		return fail(err)
	}
	if err := warm(ctx, slot, loaded); err != nil {
		return fail(err)
	}
	instance, away, err := n.adopt(ctx, slot, loaded)
	if away != nil {
		return ingress.Reload{Outcome: "failed", Error: away.Error()}
	}
	if err != nil {
		return fail(err)
	}
	if current != nil && (current.version != loaded.version || current.prefix != loaded.prefix) {
		slot.before = current.assets
	}
	n.sweep(slot, loaded)
	adopted := []any{"event", "deployment_adopted", "generation", slot.current.Load().id, "version", loaded.version, "prefix", loaded.prefix}
	if slot.hostname != "" {
		adopted = append(adopted, "app", slot.id, "engine", instance.ID)
	}
	n.log.Info("deployment adopted in place", adopted...)
	if n.cells != nil {
		n.cells.alarms.lookAgain()
	}
	return ingress.Reload{Outcome: "adopted", Generation: slot.current.Load().id, Version: loaded.version, Prefix: loaded.prefix}
}

func (s *appSlot) failure() *ingress.Reload {
	s.loading.Lock()
	defer s.loading.Unlock()
	return s.failed
}

func (n *Node) adopt(ctx context.Context, slot *appSlot, d *deployment) (instance *enginehost.Instance, away, err error) {
	slot.loading.Lock()
	defer slot.loading.Unlock()
	if instance, away = slot.process.Current(); away != nil {
		return nil, away, nil
	}
	if err := n.install(ctx, slot, instance, d); err != nil {
		return nil, nil, err
	}
	slot.replica.serving(instance.ID)
	slot.failed = nil
	return instance, nil, nil
}

func (n *Node) Healthy(ctx context.Context) bool {
	if !n.eachTried() {
		return false
	}
	for _, s := range n.slots.engines {
		if s.idle > 0 {
			if s.process.Cold() || s.available() {
				return n.fleetReady.Load() && n.cells.handle.Healthy(ctx)
			}
			continue
		}
		if _, err := s.members[0].serving(); err == nil {
			return n.fleetReady.Load() && n.cells.handle.Healthy(ctx)
		}
	}
	return false
}

func (n *Node) eachTried() bool {
	return !n.slots.dedicated() || !slices.ContainsFunc(n.slots.ordered, func(app *appSlot) bool {
		return app.idle == 0 && !app.tried.Load()
	})
}

func (s *engineSlot) available() bool {
	i, err := s.process.Current()
	return err == nil && s.pressured.Load() != i
}

const authorityWait = 10 * time.Second

var errNoAuthority = errors.New("node authority was not established before wake scan")

func bootAuthorityWait(leaseTTLMs uint64) time.Duration {
	return authorityWait + time.Duration(leaseTTLMs)*time.Millisecond
}

func gainAuthority[E error](ctx context.Context, healthy func(context.Context) bool, wait time.Duration, abandon func(),
	blocked func() (E, bool)) error {
	err := awaitAuthority(ctx, healthy, wait)
	if err == nil {
		return nil
	}
	abandon()
	if holder, found := blocked(); found && errors.Is(err, errNoAuthority) {
		return fmt.Errorf("%w: %s", err, holder.Error())
	}
	return err
}

func awaitAuthority(ctx context.Context, healthy func(context.Context) bool, wait time.Duration) error {
	deadline := time.Now().Add(wait)
	for !healthy(ctx) {
		if time.Now().After(deadline) {
			return errNoAuthority
		}
		select {
		case <-ctx.Done():
			return stoppedBooting{cause: context.Cause(ctx), waiting: "the node's authority"}
		case <-time.After(5 * time.Millisecond):
		}
	}
	return nil
}

const stateWait = 2 * time.Second

func (n *Node) State(ctx context.Context) string {
	state := map[string]any{
		"ownership": n.config.Durable.Scheme(), "node": n.config.Name,
		"engine_restarts": n.process.Restarts(), "requests_running": n.cells.host.Stats().Workers,
	}
	if n.config.LogDropped != nil {
		state["log_lines_dropped"] = n.config.LogDropped()
	}
	asking, cancel := context.WithTimeout(ctx, stateWait)
	snapshot, actorErr := n.cells.handle.Snapshot(asking)
	cancel()
	if actorErr == nil {
		report, _ := json.Marshal(snapshot.State)
		_ = json.Unmarshal(report, &state)
	} else {
		state["actor_error"] = actorErr.Error()
	}
	n.stateFields(state, snapshot, actorErr)
	state["parts"] = n.parts.view()
	var pools []*wire.PoolCensus
	if instance, err := n.process.Current(); err == nil {
		state["engine_pid"] = instance.Pid
		usage := instance.Node.Usage()
		state["engine_connection"] = map[string]any{
			"ops": usage.OpsOut, "streams": usage.Streams, "stream_bytes": usage.StreamData, "unsent_bytes": usage.Unsent,
			"line_held": usage.LineHeld,
		}
		asking, cancel := context.WithTimeout(ctx, stateWait)
		if census, err := instance.Census(asking); err == nil {
			pools = census
			if pools == nil {
				pools = []*wire.PoolCensus{}
			}
		}
		cancel()
	} else {
		state["engine_error"] = err.Error()
	}
	stats := n.cells.host.Stats()
	state["cells"], state["engine_requests_refused"], state["engine_events_dropped"] = stats.Cells, stats.Refused, stats.Dropped
	state["cpu_limit_exceeded"] = n.cpuLimits.view()
	settings := map[string]any{}
	for _, set := range n.config.Settings {
		settings[set.Name] = map[string]string{"value": set.Value, "from": set.From.String()}
	}
	state["settings"] = settings
	state["engine_requests_unanswered"] = n.process.Unanswered()
	state["worker_requests_refused"], state["worker_requests_waited"] = n.busy.refused.Load(), n.busy.waited.Load()
	state["engine_messages_invalid"] = n.process.Invalid()
	if current := n.current.Load(); current != nil {
		state["generation"], state["version"], state["script"] = current.id, current.version, current.script
		deployment := map[string]any{"version": current.version, "prefix": current.prefix, "generation": current.id}
		if actorErr == nil {
			deployment["swapping"], deployment["cells"] = snapshot.Swapping, snapshot.Generations
		}
		deployment["draining"], deployment["isolates"] = n.surface.drainingView(pools), isolateCensus(pools, current.id, current.script)
		state["deployment"] = deployment
	}
	if n.slots.dedicated() {
		engines := make(map[string]any, len(n.slots.ordered))
		for _, slot := range n.slots.ordered {
			entry := map[string]any{"host": slot.hostname, "engine": slot.name, "class": slot.class.String(), "restarts": slot.process.Restarts(), "ready": false}
			if slot.customer != "" {
				entry["customer"] = slot.customer
			}
			if i, err := slot.process.Current(); err == nil {
				entry["pid"], entry["instance"] = i.Pid, i.ID
				entry["pressured"] = slot.pressured.Load() == i
				if g := slot.current.Load(); g != nil && g.instance == i {
					entry["ready"], entry["version"], entry["generation"] = true, g.version, g.id
				}
			} else {
				entry["cold"] = slot.process.Cold()
				entry["error"] = err.Error()
			}
			entry["draining"] = slot.surface.drainingView(nil)
			engines[slot.id] = entry
		}
		state["engines"] = engines
		if n.slots.servesCustomers {
			state["serves_customers"] = true
		}
	}
	text, _ := json.Marshal(state)
	return string(text)
}

func (n *Node) Reload(ctx context.Context) ingress.Reload { return n.reload(ctx, true) }

func (n *Node) Shutdown(preserve bool) {
	n.stopOnce.Do(func() {
		n.preserve.Store(preserve)
		close(n.stopping)
	})
}
