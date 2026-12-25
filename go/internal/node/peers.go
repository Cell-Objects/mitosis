package node

import (
	"context"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/actor"
	"github.com/Cell-Objects/mitosis-go/go/internal/alarm"
	"github.com/Cell-Objects/mitosis-go/go/internal/alarm/fleetclock"
	"github.com/Cell-Objects/mitosis-go/go/internal/cli/common"
	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/actorport"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/peerauth"
	"github.com/Cell-Objects/mitosis-go/go/internal/ingress"
	"github.com/Cell-Objects/mitosis-go/go/internal/ingress/cellcall"
	"github.com/Cell-Objects/mitosis-go/go/internal/line"
	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
	"github.com/Cell-Objects/mitosis-go/go/internal/peertunnel"
	policyline "github.com/Cell-Objects/mitosis-go/go/internal/policy/line"
	wstunnel "github.com/Cell-Objects/mitosis-go/go/internal/websockets/tunnel"
)

type peering struct {
	auth      *peerauth.Auth
	client    *peertunnel.Client
	server    *peertunnel.Server
	aborts    *cellcall.Aborter
	control   *http.Client
	authorize func(http.Header) bool

	mu      sync.Mutex
	arrived map[arrival]context.CancelCauseFunc
}

type arrival struct {
	scope string
	id    peertunnel.RequestID
}

const handoffTimeout = 5 * time.Second

func tokenRefusal(status int, header http.Header, sent bool) string {
	reason, _ := common.TokenRefusal(&http.Response{StatusCode: status, Header: header}, sent)
	return reason
}

func newPeering(to *connections, log *slog.Logger, key peerauth.Key, node string, authorize func(http.Header) bool, calls cellcall.Router, sockets cellcall.Sockets, splices *wstunnel.Splices, lines policyline.Peer) (*peering, error) {
	auth, err := peerauth.New(key, node)
	if err != nil {
		return nil, err
	}
	p := &peering{auth: auth, authorize: authorize, arrived: map[arrival]context.CancelCauseFunc{}}
	p.client = peertunnel.NewClient(connect(to, peertunnel.Options{Signer: auth, Authorize: authorize, Refusal: tokenRefusal, Lines: lines}))
	p.aborts = cellcall.NewAborter(connect(to, cellcall.AborterOptions{Signer: auth, Authorize: authorize, Log: log, Lines: lines}))
	p.server = peertunnel.NewServer(connect(to, &cellcall.Owner{Router: calls, Sockets: sockets, Splices: splices}), auth, log)
	transport := line.Transport(lines.Idle)
	transport.Proxy, transport.MaxIdleConnsPerHost = nil, 4
	transport.DialContext = line.Dialer(lines.Reach, lines.Probes(), nil).DialContext
	p.control = &http.Client{
		Timeout:       handoffTimeout,
		Transport:     transport,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	return p, nil
}

func (p *peering) offers(to *connections) actor.Peers {
	return connect(to, actorport.Peers{Signer: p.auth, HTTP: p.control, Authorize: p.authorize})
}

func (p *peering) close() {
	p.aborts.Close()
	p.client.Close()
	p.control.CloseIdleConnections()
}

func (c *cells) runClock(to *connections, clock *fleetclock.Shared, config Config) (stop func()) {
	setup := connect(to, fleetclock.Setup{
		Voters: config.ClockVoters, Machine: config.Machine, MyTime: fleetclock.MachineTime, Log: c.log,
		Stopwatch: func() time.Duration { return time.Duration(alarm.StopwatchMs() * float64(time.Millisecond)) },
		Nodes:     c.otherNodes,
		Ask: func(ctx context.Context, node fleetclock.Node) (fleetclock.Reply, error) {
			return c.peers.client.AskClock(ctx, c.peers.auth, peertunnel.Peer{Node: node.Name, Addr: node.Addr})
		},
	})
	ctx, cancel := context.WithCancel(context.Background())
	var running sync.WaitGroup
	running.Go(func() { clock.Run(ctx, setup) })
	return func() { cancel(); running.Wait() }
}

func (c *cells) otherNodes(ctx context.Context) ([]fleetclock.Node, error) {
	leases, err := c.fleet.reader.Alive(ctx)
	if err != nil {
		return nil, err
	}
	var others []fleetclock.Node
	for _, lease := range leases {
		if lease.Node != c.node {
			others = append(others, fleetclock.Node{Name: lease.Node, Machine: lease.Machine, Addr: lease.Addr})
		}
	}
	return others, nil
}

func (r *router) arrived(ctx context.Context, scope string, id peertunnel.RequestID) (context.Context, func()) {
	p := r.cells.peers
	if id == (peertunnel.RequestID{}) {
		return ctx, func() {}
	}
	ctx, cancel := context.WithCancelCause(ctx)
	name := arrival{scope, id}
	p.mu.Lock()
	p.arrived[name] = cancel
	p.mu.Unlock()
	return ctx, func() {
		p.mu.Lock()
		delete(p.arrived, name)
		p.mu.Unlock()
		cancel(nil)
	}
}

func (r *router) Abort(scope string, id peertunnel.RequestID, cause error) {
	p := r.cells.peers
	p.mu.Lock()
	cancel := p.arrived[arrival{scope, id}]
	p.mu.Unlock()
	if cancel != nil {
		r.cells.log.Debug("a call another node sent here was ended by that node", "event", "peer_call_aborted",
			"cell", scope, "request_id", id, "cause", cause)
		cancel(cause)
	}
}

func routeOf(owner core.AdoptedCell) cellcall.Route {
	return cellcall.Route{Node: owner.Node, Addr: owner.Addr, Epoch: owner.Epoch, Protocol: owner.PeerProtocol}
}

func (n *Node) Locate(ctx context.Context, cell string) (bool, cellcall.Route, error) {
	routed, err := n.cells.handle.Request(ctx, cell)
	if err != nil {
		return false, cellcall.Route{}, cellError(err)
	}
	if remote, away := routed.Route.(core.RouteRemote); away {
		return false, cellcall.Route{Node: string(remote.Node), Addr: remote.Addr, Epoch: uint64(remote.Epoch), Protocol: remote.PeerProtocol}, nil
	}
	n.cells.handle.Activity(routed.Request, cell).Finish()
	return true, cellcall.Route{}, nil
}

func (n *Node) AcceptHandoff(ctx context.Context, cell string, released uint64) ingress.Handoff {
	attempt, err := n.cells.handle.AcceptHandoff(ctx, cell, released)
	if current, stale := attempt.(actor.HandoffCurrentOwner); err == nil && stale && current.Owner.Epoch <= released {
		n.cells.handle.InvalidateRemote(ctx, cell, current.Owner.Node, current.Owner.Epoch)
		attempt, err = n.cells.handle.AcceptHandoff(ctx, cell, released)
	}
	if err != nil {
		n.log.Info("did not take a cell that another node offered", "event", "handoff_declined", "cell", cell, "released_epoch", released, logline.Error(err))
		return ingress.Handoff{}
	}
	switch attempt := attempt.(type) {
	case actor.HandoffAccepted:
		return ingress.Handoff{Accepted: true, Owner: routeOf(attempt.Owner)}
	case actor.HandoffCurrentOwner:
		return ingress.Handoff{Owner: routeOf(attempt.Owner)}
	case actor.HandoffRefused:
		return ingress.Handoff{}
	}
	return ingress.Handoff{}
}
