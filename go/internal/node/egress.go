package node

import (
	"context"
	"fmt"
	"math"
	"sync"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/cellhost"
	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/egress/dial"
	"github.com/Cell-Objects/mitosis-go/go/internal/egress/fetch"
	callfetch "github.com/Cell-Objects/mitosis-go/go/internal/enginecalls/fetch"
	callkv "github.com/Cell-Objects/mitosis-go/go/internal/enginecalls/kv"
	callqueue "github.com/Cell-Objects/mitosis-go/go/internal/enginecalls/queue"
	callr2 "github.com/Cell-Objects/mitosis-go/go/internal/enginecalls/r2"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/bucket"
	policyline "github.com/Cell-Objects/mitosis-go/go/internal/policy/line"
	policyoutcome "github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
	"github.com/Cell-Objects/mitosis-go/go/internal/r2"
	"github.com/Cell-Objects/mitosis-go/go/internal/r2/worker"
	"github.com/Cell-Objects/mitosis-go/go/internal/servicebindings"
	tcpclient "github.com/Cell-Objects/mitosis-go/go/internal/tcp/client"
	tcphost "github.com/Cell-Objects/mitosis-go/go/internal/tcp/host"
	wsclient "github.com/Cell-Objects/mitosis-go/go/internal/websockets/client"
	"github.com/Cell-Objects/mitosis-go/go/internal/websockets/outbound"
)

type egress struct {
	client           *fetch.Client
	r2               *worker.Service
	queues           *callqueue.Dispatcher
	services, assets func() int
	sockets          *outbound.Handler
	stop             context.CancelFunc
	loops            sync.WaitGroup
}

func (n *Node) wayOut() dial.Config {
	return connect(n.parts, dial.Config{Policy: n.config.Egress, Log: n.slots.logOf, Probes: n.config.Lines.Origin.Probes,
		Internal: dial.NewInternal(n.config.Internal.Addr(), n.config.Advertise), Site: n.config.Public.Addr()})
}

func newEgress(n *Node) (*egress, error) {
	origin := n.config.Lines.Origin
	dialer := dial.New(n.wayOut())
	client, err := fetch.New(connect(n.parts, fetch.Config{
		Dialer: dialer, Timeout: origin.Reach, IdleTimeout: origin.Idle, LetGo: origin.LetGo, Ping: origin.Ping,
		PingAnswer: origin.PingAnswer, Sessions: origin.Sessions, Proxy: fetch.ProxyFromEnvironment(),
	}))
	if err != nil {
		return nil, err
	}
	host, gate, log := n.cells.host, n.cells.gate, n.log
	e := &egress{client: client}
	ctx, stop := context.WithCancel(context.Background())
	e.stop = stop

	callfetch.Register(host, connect(n.parts, callfetch.Options{Client: client, Gate: gate, Log: log,
		Tenant: func(r *cellhost.Request) string { return r.App },
	}))
	e.sockets = outbound.Register(host, connect(n.parts, outbound.Options{
		Client: outboundClient(n.parts, dialer, origin.Socket), Sockets: n.cells.sockets,
		Core: outboundCore{n.cells}, Cells: host, Parking: n.cells.parking, Log: log,
		WorkerSockets: int(min(n.cells.outboundPins, math.MaxInt32)),
		Tenant:        func(r *cellhost.Request) string { return r.App },
	}))
	tcphost.Register(host, connect(n.parts, tcphost.Options{
		Client: tcpClient(n.parts, dialer, origin), Table: n.cells.tcp,
		Tenant: func(r *cellhost.Request) string { return r.App },
	}))
	e.services, e.assets = servicebindings.Register(host, connect(n.parts, servicebindings.Options{Caller: workers{n}.caller, Gate: gate, Sockets: n.cells.sockets}))
	e.queues = callqueue.Register(host, connect(n.parts, callqueue.Options{Consumers: workers{n}, Cells: n.cells.calls, Gate: gate, Log: log, NameOf: n.slots.scriptName,
		MaxInFlight: testQueueBatches(n.config.Getenv), SwapGrace: n.cells.settings.queueSwapGrace,
		CannotStartDelay: n.cells.settings.queueCannotStartDelay}))
	callkv.Register(host, blobs{n.config.Durable}, log)
	n.buckets = r2.New(connect(n.parts, r2.Options{Fleet: n.config.Durable, Logger: log, LogOf: n.slots.logOf, Dial: r2.Dialing(dialer)}))
	e.r2 = worker.New(n.buckets, connect(n.parts, worker.Options{Logger: log}))
	e.loops.Go(func() { e.r2.Run(ctx) })
	callr2.Register(host, connect(n.parts, callr2.Options{Service: e.r2, Gate: gate, Log: log, Caller: n.r2Caller}))
	return e, nil
}

func (n *Node) r2Caller(r *cellhost.Request) (worker.Caller, error) {
	g, by, err := n.callerOf(r)
	if err != nil {
		return worker.Caller{}, err
	}
	caller := worker.Caller{Worker: by.id(), Buckets: map[string]bool{}, Openers: map[string]bool{}, Generation: g.id}
	if n.slots.dedicated() {
		caller.Tenant = g.slot.id
	}
	for _, binding := range by.worker.GetR2Bindings() {
		caller.Buckets[binding.GetValue()] = true
	}
	for _, opener := range by.worker.GetR2RemoteOpeners() {
		caller.Openers[opener] = true
	}
	return caller, nil
}

func (e *egress) close(ctx context.Context) {
	e.sockets.Close()
	e.queues.Close()
	e.r2.Close(ctx)
	e.stop()
	e.loops.Wait()
	e.client.Close()
}

type blobs struct{ store *bucket.Store }

func (b blobs) Get(ctx context.Context, key string) policyoutcome.Read[[]byte] {
	result := b.store.Lookup(ctx, key)
	_, _, err := policyoutcome.Get(result)
	if err != nil {
		return policyoutcome.Failed[[]byte]{Err: storeError{"the KV value could not be read", err}}
	}
	return result
}

func (b blobs) Put(ctx context.Context, key string, value []byte) error {
	if err := b.store.Put(ctx, key, value); err != nil {
		return storeError{"the KV value could not be stored", err}
	}
	return nil
}

func (b blobs) List(ctx context.Context, prefix string) ([]string, error) {
	objects, err := b.store.List(ctx, prefix)
	if err != nil {
		return nil, storeError{"the KV values could not be listed", err}
	}
	keys := make([]string, len(objects))
	for i, object := range objects {
		keys[i] = object.Key
	}
	return keys, nil
}

func (b blobs) DeleteMany(ctx context.Context, keys []string) ([]string, error) {
	gone := b.store.DeleteMany(ctx, keys)
	if len(gone) != len(keys) {
		return gone, fmt.Errorf("%d of %d KV values could not be deleted", len(keys)-len(gone), len(keys))
	}
	return gone, nil
}

type storeError struct {
	text string
	err  error
}

func (e storeError) Error() string { return e.text }
func (e storeError) Unwrap() error { return e.err }

type outboundCore struct{ c *cells }

func (o outboundCore) WebSocketOpened(ctx context.Context, cell string, ws uint64, kind core.WebSocketKind) error {
	if tcphost.IsID(ws) {
		return errNumberOfTCP
	}
	return o.c.handle.WebSocketOpened(ctx, cell, ws, kind)
}

func (o outboundCore) WebSocketClosed(cell string, ws uint64) { o.c.handle.WebSocketClosed(cell, ws) }

func outboundClient(to *connections, dialer *dial.Dialer, lines policyline.OriginSocket) *wsclient.Client {
	config := connect(to, wsclient.Config{Dialer: dialer})
	config.Handshake, config.WriteStall, config.Linger = outboundTimers(lines)
	return wsclient.New(config)
}

func tcpClient(to *connections, dialer *dial.Dialer, lines policyline.Origin) *tcpclient.Client {
	return tcpclient.New(connect(to, tcpclient.Config{
		Dialer: dialer, Reach: lines.Reach, Stall: lines.Socket.Stall, Linger: lines.Socket.Linger,
	}))
}

func outboundTimers(lines policyline.OriginSocket) (handshake, stall, linger time.Duration) {
	return lines.Handshake, lines.Stall, lines.Linger
}
