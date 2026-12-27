package node

import (
	"context"
	"log/slog"
	"net/http"
	"sync"

	"github.com/Cell-Objects/mitosis-go/go/internal/actor"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/actorport"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/bucket"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/leases"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/peerauth"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/place"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/stopwatch"
	"github.com/Cell-Objects/mitosis-go/go/internal/ingress/shutdown"
	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
	"github.com/Cell-Objects/mitosis-go/go/internal/nodelog/leader"
	"github.com/Cell-Objects/mitosis-go/go/internal/nodelog/leader/lanes"
	"github.com/Cell-Objects/mitosis-go/go/internal/nodelog/leader/record"
	"github.com/Cell-Objects/mitosis-go/go/internal/nodelog/store"
	"github.com/Cell-Objects/mitosis-go/go/internal/nodelog/takeover"
	"github.com/Cell-Objects/mitosis-go/go/internal/nodelog/transport"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/decisions"
	policyline "github.com/Cell-Objects/mitosis-go/go/internal/policy/line"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/parts"
	"github.com/Cell-Objects/mitosis-go/go/internal/replica/replicator"
	"github.com/Cell-Objects/mitosis-go/go/internal/testhooks"
)

type registrable interface {
	Register(shipper replicator.Shipper, bundler replicator.Bundler) (unregister func(), ok bool)
}

type logRegistration struct {
	mu           sync.Mutex
	shipper      replicator.Shipper
	bundler      replicator.Bundler
	wanted, last uint64
	current      registrable
	installed    func()
}

func (l *logRegistration) install(next registrable) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.drop()
	l.current = next
	if l.wanted != 0 {
		l.add()
	}
}

func (l *logRegistration) add() {
	if unregister, ok := l.current.Register(l.shipper, l.bundler); ok {
		l.installed = unregister
	}
}

func (l *logRegistration) drop() {
	if l.installed != nil {
		l.installed()
		l.installed = nil
	}
}

func (l *logRegistration) register(shipper replicator.Shipper, bundler replicator.Bundler) (unregister func()) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.shipper, l.bundler = shipper, bundler
	l.drop()
	l.last++
	number := l.last
	l.wanted = number
	if l.current != nil {
		l.add()
	}
	return sync.OnceFunc(func() {
		l.mu.Lock()
		defer l.mu.Unlock()
		if l.wanted != number {
			return
		}
		l.wanted = 0
		l.drop()
	})
}

type stoppable interface {
	RequestStop()
	Halt(cause error)
}

type slotReplicator struct {
	logs *logRegistration
	sink interface {
		replicator.Shipper
		replicator.Bundler
	}
	current func() stoppable
	close   func(ctx context.Context) error
	log     *slog.Logger
}

var _ leader.Replicator = slotReplicator{}

func (s slotReplicator) Register() (func(), error) { return s.logs.register(s.sink, s.sink), nil }

func (s slotReplicator) RequestStop() {
	if current := s.current(); current != nil {
		current.RequestStop()
	}
}

func (s slotReplicator) Abandon() { s.RequestStop() }

func (s slotReplicator) Close(ctx context.Context) error {
	err := s.close(ctx)
	if err != nil && ctx.Err() == nil {
		if s.log != nil {
			s.log.Warn("the replicator did not close cleanly", "event", "replicator_close_failed", logline.Error(err))
		}
		return nil
	}
	return err
}

type nodeLog struct {
	log        *slog.Logger
	fleet      bool
	session    string
	follower   leader.Follower
	handler    *transport.Handler
	manager    *leader.Manager
	recoverer  *takeover.Recoverer
	replicator leader.Replicator

	mu    sync.Mutex
	owner *leader.Owner
}

type nodeLogConfig struct {
	Env              *actor.SystemEnv     `required:"the node's clock: fleet time, and a stopwatch that counts while the machine sleeps"`
	Watch            *stopwatch.Watch     `required:"judges whether another node's lease ended, by this node's own stopwatch"`
	Stamps           *place.Stamps        `required:"names this run as the writer of every log record it writes"`
	Former           func(place.Run) bool `required:"a claim this node's own former run left would wait to go stale"`
	Parts            *connections         `required:"the list this node reports its parts on"`
	Log              *slog.Logger
	Node, Generation string
	DataRoot         string
	Fleet            bool
	Durable          *bucket.Store            `required:"the fleet's bucket"`
	Lease            *leases.Store            `required:"carries the log's state"`
	Nudge            actorport.Nudger         `required:"asks the actor for a lease write"`
	Peers            actorport.CapacitySource `required:"the nodes that may be asked to keep copies"`
	Auth             *peerauth.Auth           `required:"signs and checks what nodes send each other"`
	Authorize        func(http.Header) bool   `required:"adds the operator token to a call to another node"`
	Replicated       *replicated              `required:"the replicator the log is installed in"`
	Slots            *appSlots                `required:"the node's engines, whose replicators the log is installed in"`
	LeaseTTLMs       uint64
	Getenv           func(string) (string, bool) `required:"the settings"`
	Lines            policyline.Peer
}

func newNodeLog(config nodeLogConfig) (*nodeLog, error) {
	if err := parts.Check(config); err != nil {
		return nil, err
	}
	to := config.Parts
	policy, err := leader.PolicyFrom(config.Getenv)
	if err != nil {
		return nil, err
	}
	session := config.Node + "/" + config.Generation
	testhooks.SetSession(session)
	config.Durable = testLogOutage(config.Durable, config.Getenv)
	records := record.NewStore(config.Durable, config.Stamps)
	follower := store.New(config.DataRoot, followerFS(config.Getenv), records, config.Node, config.Log)
	client := transport.NewClientOn(config.Auth, actorport.Authorize(config.Authorize), nil, config.Lines)
	health := &transport.Health{}
	var coverage interface {
		leader.Coverage
		takeover.Cells
	} = connect(to, actorport.Coverage{Current: func() actorport.LogCoverage {
		if current := config.Replicated.replicator(); current != nil {
			return current
		}
		return nil
	}})
	if config.Slots.dedicated() {
		coverage = dedicatedCoverage{dedicatedReplicas{config.Slots}}
	}
	recruits := connect(to, &actorport.CapacityPeers{Source: config.Peers})
	manager := leader.NewManager(connect(to, leader.Config{
		Session: session, Bucket: config.Durable, Records: records,
		Lease: connect(to, actorport.LeaseLog{Store: config.Lease, Actor: config.Nudge}),
		Peers: recruits, Followers: recruits, Coverage: coverage,
		Transport: connect(to, &lanes.Transport{Transport: client, Policy: &policy, Health: health, Log: config.Log}),
		Health:    health, Policy: policy, Settings: leader.SettingsFrom(config.Getenv), Clock: logClock{config.Env}, Log: config.Log,
	}))
	recoverer := takeover.New(connect(to, judgedBy(takeover.Config{
		Node: config.Node, Session: session,
		Bucket: takeover.FleetBucket{Store: config.Durable}, Records: connect(to, actorport.Records{Store: records}),
		Leases:    connect(to, actorport.Leases{Bucket: config.Durable}),
		Members:   actorport.Members{Leases: connect(to, actorport.Leases{Bucket: config.Durable}), TTLMs: config.LeaseTTLMs},
		Followers: connect(to, takeover.PeerFollowers{Transport: client}), Cells: coverage,
		Bundles: connect(to, actorport.Bundles{Index: manager.Bundles()}), Facets: config.Replicated.ledger, Clock: logClock{config.Env}, Log: config.Log,
		Former: config.Former,
	}, config.Watch)))
	handler := transport.NewHandler(follower, config.Auth, logClock{config.Env}, config.Log)
	l := &nodeLog{
		log: config.Log, fleet: config.Fleet, session: session, handler: handler, manager: manager, recoverer: recoverer,
		follower: connect(to, leader.Follower{Store: follower, Streams: handler}),
	}
	one := func(r *replicated) slotReplicator {
		return slotReplicator{
			logs: &r.logs, sink: connect(to, actorport.LogSink{Manager: manager, Recoverer: recoverer}),
			current: func() stoppable {
				if current := r.replicator(); current != nil {
					return current
				}
				return nil
			},
			close: r.slot.Close,
			log:   config.Log,
		}
	}
	l.replicator = one(config.Replicated)
	if config.Slots.dedicated() {
		var slots logSlots
		for _, s := range config.Slots.engines {
			slots = append(slots, one(s.replica))
		}
		l.replicator = slots
	}
	return l, nil
}

func judgedBy(config takeover.Config, leases *stopwatch.Watch) takeover.Config {
	config.Judge = leases.Judge
	config.Claims = stopwatch.New(takeover.ClaimTTLMs)
	return config
}

func followerEligible(getenv func(string) (string, bool)) bool {
	if !decisions.FollowerNeedsPersistentDir {
		return true
	}
	return persistentDir(getenv)
}

func (l *nodeLog) start() error {
	owner, err := leader.NewOwner(l.manager, l.recoverer, l.replicator, l.fleet)
	if err != nil {
		return err
	}
	if err := owner.Start(&l.follower); err != nil {
		owner.Abandon()
		return err
	}
	l.mu.Lock()
	l.owner = owner
	l.mu.Unlock()
	return nil
}

func (l *nodeLog) running() *leader.Owner {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.owner
}

func (l *nodeLog) abandon() {
	if owner := l.running(); owner != nil {
		owner.Abandon()
	}
}

func (l *nodeLog) Quiesce(ctx context.Context) error {
	owner := l.running()
	if owner == nil {
		return parts.Cannot("say that the last saves are safe", "the node log never started")
	}
	if !owner.QuiesceAndSeal(ctx) {
		return shutdown.ErrDeadline
	}
	return nil
}

func (l *nodeLog) Stop(ctx context.Context) bool {
	owner := l.running()
	if owner == nil {
		l.handler.Close()
		return true
	}
	return owner.Shutdown(ctx)
}
