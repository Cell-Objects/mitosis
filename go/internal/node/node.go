package node

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/alarm/fleetclock"
	"github.com/Cell-Objects/mitosis-go/go/internal/cellhost"
	"github.com/Cell-Objects/mitosis-go/go/internal/egress/dial"
	"github.com/Cell-Objects/mitosis-go/go/internal/enginehost"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/bucket"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/peerauth"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/place"
	"github.com/Cell-Objects/mitosis-go/go/internal/ingress"
	"github.com/Cell-Objects/mitosis-go/go/internal/ingress/assets"
	"github.com/Cell-Objects/mitosis-go/go/internal/ingress/optoken"
	"github.com/Cell-Objects/mitosis-go/go/internal/ingress/requesturl"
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
	EngineOutput    func(line string, whose ...slog.Attr) `optional:"the engine's lines go to the node's log"`
	Console         func(ConsoleLine)                     `optional:"the lines a Worker prints are dropped"`
	EngineTiming    enginehost.Timing
	Public          net.Listener `required:"the clients' listener"`
	Internal        net.Listener `required:"the other nodes' and the operator's listener"`
	Advertise       string
	Announce        io.Writer `required:"takes the line that says the node listens"`
	OperatorToken   string
	TrustForwarded  bool
	ShowErrors      bool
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
	first  *appSlot
	slots  *appSlots
	server *ingress.Server
	cells  *cells

	buckets  *r2.Store
	outbound *egress

	stopping   chan struct{}
	stopOnce   sync.Once
	preserve   atomic.Bool
	cpuLimitMs uint64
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
	if n.slots, err = configuredSlots(config); err != nil {
		return err
	}
	config.Log = n.slots.log
	config.Durable = config.Durable.LogTo(config.Log)
	n.config, n.log, n.first = config, config.Log, n.slots.ordered[0]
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
		if n.first.deployed, err = n.awaitDeployment(ctx); err != nil {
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
			if n.first.process == nil {
				return nil, errNoEngineYet
			}
			return n.first.process.Current()
		},
		DataRoot: config.DataRoot, Fleet: fleet,
		Log: config.Log, Node: config.Name, Region: config.Region, Addr: config.Advertise,
		Slots: n.slots, MainDir: config.Engine.DataDir,
		Root: filepath.Join(n.first.dir(config.Engine.DataDir), "cells"), State: config.StateDir, Getenv: config.Getenv, Lines: config.Lines, RequestID: requestID,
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
			return slot.at(instance), nil
		},
		MayRun: n.mayRun,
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
	n.cells.host.HandleEvents(cellhost.KindGenerationDrained, n.generationDrained, cellhost.Unchecked{})

	if names := n.cells.host.Unserved(); len(names) > 0 {
		return fmt.Errorf("the node is wired wrong: the handlers of %s do not agree with the engine protocol's registry", strings.Join(names, ", "))
	}

	if err := n.startEngines(config, own.engineOOMScoreAdd); err != nil {
		return err
	}
	if err := n.awaitEngines(ctx); err != nil {
		return err
	}

	n.server = ingress.New(connect(to, ingress.Config{
		AppHealthy: n.appHealthy, PublicDeployment: n.publicDeployment, ReloadApp: n.reloadSelected,
		Deployment: n.deployment, Cells: n.cells.calls, Sockets: n.cells.sockets, Node: n, Verifier: n.cells.peers.auth,
		Aborts: n.cells.router, Tunnel: n.cells.peers.server, Splices: n.cells.splices,
		Operator:  operator,
		URLs:      connect(to, &requesturl.Builder{TrustForwarded: config.TrustForwarded, ParsesAsURL: config.ParsesAsURL}),
		RequestID: requestID,
		Log:       config.Log, ShowErrors: config.ShowErrors, MaxBody: config.MaxBody, NodeLog: n.cells.nodeLog.handler, Lines: config.Lines,
		VisitorConnections: n.cells.visitors.Connections, Unfinished: n.cells.unfinished,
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
				if _, err := n.first.process.Wait(watching); err != nil {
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

var errNoEngineYet = errors.New("no engine was started yet")
