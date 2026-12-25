package node

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"sync"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/cellhost"
	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/egress/dial"
	"github.com/Cell-Objects/mitosis-go/go/internal/egress/fetch"
	"github.com/Cell-Objects/mitosis-go/go/internal/engine/conn"
	"github.com/Cell-Objects/mitosis-go/go/internal/engine/wire"
	callfetch "github.com/Cell-Objects/mitosis-go/go/internal/enginecalls/fetch"
	callkv "github.com/Cell-Objects/mitosis-go/go/internal/enginecalls/kv"
	callqueue "github.com/Cell-Objects/mitosis-go/go/internal/enginecalls/queue"
	callr2 "github.com/Cell-Objects/mitosis-go/go/internal/enginecalls/r2"
	"github.com/Cell-Objects/mitosis-go/go/internal/enginecalls/service"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/bucket"
	"github.com/Cell-Objects/mitosis-go/go/internal/ingress"
	"github.com/Cell-Objects/mitosis-go/go/internal/ingress/cellcall"
	"github.com/Cell-Objects/mitosis-go/go/internal/peertunnel"
	policyline "github.com/Cell-Objects/mitosis-go/go/internal/policy/line"
	policyoutcome "github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
	"github.com/Cell-Objects/mitosis-go/go/internal/r2"
	"github.com/Cell-Objects/mitosis-go/go/internal/r2/worker"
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

func newEgress(n *Node) (*egress, error) {
	origin := n.config.Lines.Origin
	dialer := dial.New(connect(n.parts, dial.Config{Policy: n.config.Egress, Log: n.log, Probes: origin.Probes}))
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
	e.services, e.assets = service.Register(host, connect(n.parts, service.Options{Workers: workers{n}, Gate: gate, Sockets: n.cells.sockets, Log: log}))
	e.queues = callqueue.Register(host, connect(n.parts, callqueue.Options{Consumers: workers{n}, Cells: n.cells.calls, Gate: gate, Log: log,
		MaxInFlight: testQueueBatches(n.config.Getenv), SwapGrace: n.cells.settings.queueSwapGrace,
		CannotStartDelay: n.cells.settings.queueCannotStartDelay}))
	callkv.Register(host, blobs{n.config.Durable}, log)
	n.buckets = r2.New(connect(n.parts, r2.Options{Fleet: n.config.Durable, Logger: log, Dial: r2.Dialing(dialer)}))
	e.r2 = worker.New(n.buckets, connect(n.parts, worker.Options{Logger: log}))
	e.loops.Go(func() { e.r2.Run(ctx) })
	callr2.Register(host, connect(n.parts, callr2.Options{Service: e.r2, Gate: gate, Log: log, Caller: func(r *cellhost.Request) (worker.Caller, error) {
		g := n.running(r.Node, r.App, r.Generation())
		if g == nil {
			return worker.Caller{}, errors.New("the engine runs no deployment of this node")
		}
		caller := worker.Caller{Worker: g.script, Buckets: map[string]bool{}, Openers: map[string]bool{}, Generation: g.id}
		if n.slots.dedicated() {
			caller.Tenant = g.app
		}
		for _, binding := range g.worker.GetR2Bindings() {
			caller.Buckets[binding.GetValue()] = true
		}
		for _, opener := range g.worker.GetR2RemoteOpeners() {
			caller.Openers[opener] = true
		}
		return caller, nil
	}}))
	return e, nil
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

type workers struct{ n *Node }

func (n *Node) running(node *conn.Node, app string, id uint64) *generation {
	slot := &n.appSlot
	if n.slots.dedicated() {
		index := id >> 32
		if index == 0 || index > uint64(len(n.slots.ordered)) {
			return nil
		}
		slot = n.slots.ordered[index-1]
	}
	g := slot.surface.generation(id)
	if g == nil || g.instance.Node != node || n.slots.dedicated() && g.app != app {
		return nil
	}
	return g
}

func (w workers) target(caller *cellhost.Request, generation uint64, script string, bound bool) (*generation, error) {
	return w.targetOf(caller.Node, caller.App, caller.Generation(), generation, script, bound)
}

func (w workers) targetOf(node *conn.Node, app string, running, generation uint64, script string, bound bool) (*generation, error) {
	g := w.n.running(node, app, running)
	if g == nil || g.id != generation {
		return nil, &service.Error{Kind: wire.ErrorKind_ERROR_KIND_NOT_FOUND, Message: "the caller's generation is not the one this node serves"}
	}
	if bound && !slices.ContainsFunc(g.worker.GetServices(), func(b *wire.ServiceBinding) bool { return b.GetScript() == script }) ||
		script != g.script {
		return nil, noService(script)
	}
	return g, nil
}

func noService(script string) error {
	return &service.Error{Kind: wire.ErrorKind_ERROR_KIND_NOT_FOUND, Message: "no service Worker for script " + script}
}

func (w workers) Fetch(ctx context.Context, caller *cellhost.Request, target service.Target, request *service.Request) (*cellcall.Response, error) {
	g, err := w.target(caller, target.Generation, target.Script, true)
	if err != nil {
		return nil, err
	}
	if target.Entrypoint != nil {
		return nil, &service.Error{Kind: wire.ErrorKind_ERROR_KIND_UNSUPPORTED, Message: "a named entrypoint of a service binding"}
	}
	response, err := g.Fetch(ctx, &ingress.Request{Method: request.Method, URL: request.URL, Header: request.Header, Body: request.Body})
	var lost *EngineError
	if errors.As(err, &lost) {
		return nil, &service.Error{Kind: wire.ErrorKind_ERROR_KIND_RUNTIME_FAILED, Message: err.Error()}
	}
	return response, err
}

func (w workers) Asset(_ context.Context, caller *cellhost.Request, target service.Target, request *service.Request) (*cellcall.Response, error) {
	g, err := w.target(caller, target.Generation, target.Script, false)
	if err != nil {
		return nil, err
	}
	if g.assets == nil {
		return nil, &service.Error{Kind: wire.ErrorKind_ERROR_KIND_NOT_FOUND, Message: "no asset resolver for script " + target.Script}
	}
	found, err := g.assets.Binding(request.URL, request.Method, request.Header)
	if err != nil {
		return nil, err
	}
	response := &cellcall.Response{Status: found.Status, Header: found.Header}
	if found.Body != nil {
		response.Body = peertunnel.Body{Stream: found.Body, Length: found.Length}
	}
	return response, nil
}

func (w workers) RPC(ctx context.Context, caller *cellhost.Request, target service.Target, operation *wire.RpcOperation) ([]byte, error) {
	g, err := w.target(caller, target.Generation, target.Script, true)
	if err != nil {
		return nil, err
	}
	reply, err := g.command(ctx, &wire.ToEngine{Msg: &wire.ToEngine_RpcWorker{RpcWorker: &wire.RpcWorker{
		Generation: g.id, Tenant: g.worker.GetTenant(), Script: g.script, Entrypoint: target.Entrypoint, Operation: operation,
	}}})
	if err != nil {
		return nil, err
	}
	return reply.GetRpcWorkerReply().GetResult(), nil
}

func (w workers) Deliver(ctx context.Context, queue string, _ uint64, script string, batch *wire.QueueMessages) callqueue.Delivery {
	g := w.n.current.Load()
	if w.n.slots.dedicated() {
		g = nil
		if app, err := w.n.slots.forCell(queue); err == nil && app.id == script {
			g = app.current.Load()
		}
	}
	if g == nil || g.script != script {
		return callqueue.NotRun{Err: fmt.Errorf("no Queue consumer Worker for script %s", script), Why: callqueue.Swap}
	}
	waiting, stop := context.WithTimeout(ctx, w.n.cells.settings.admissionWait)
	defer stop()
	options := conn.Options[*wire.FromEngine]{Queue: waiting}
	o, err := g.ask(ctx, &wire.ToEngine{Msg: &wire.ToEngine_QueueBatch{QueueBatch: &wire.QueueBatch{
		Generation: g.id, Tenant: g.worker.GetTenant(), Script: g.script, Batch: batch,
	}}}, options)
	own := consumerRetryDelay(g.worker, batch.GetQueue())
	if err != nil {
		return callqueue.NotRun{Err: err, Why: callqueue.Broken, RetryDelay: own}
	}
	switch o := o.(type) {
	case conn.Answered[*wire.FromEngine]:
		return callqueue.Ran{Result: o.Reply.GetQueueBatchReply().GetResult()}
	case conn.Refused[*wire.FromEngine]:
		return callqueue.NotRun{Err: o.Err, Why: refusedFor(o.Err.Kind), RetryDelay: own}
	case conn.Failed[*wire.FromEngine]:
		return callqueue.Lost{Err: o.Err}
	case conn.Unknown[*wire.FromEngine]:
		var abandoned *conn.AbandonedError
		switch {
		case o.Sent && errors.As(o.Cause, &abandoned):
			return callqueue.Lost{Err: context.Cause(ctx)}
		case o.Sent:
			return callqueue.Lost{Err: &EngineError{Err: o.Cause}}
		}
		if errors.Is(o.Cause, conn.ErrTooLarge) {
			return callqueue.NotRun{Err: o.Cause, Why: callqueue.Broken, RetryDelay: own}
		}
		return callqueue.NotRun{Err: o.Cause, Why: callqueue.Capacity}
	}
	return callqueue.Lost{Err: conn.ErrOf(o)}
}

func consumerRetryDelay(worker *wire.Worker, queue string) time.Duration {
	for _, consumer := range worker.GetQueueConsumers() {
		if consumer.GetQueue() == queue {
			return time.Duration(consumer.GetRetryDelay()) * time.Second
		}
	}
	return 0
}

var (
	noRoom  = []wire.ErrorKind{wire.ErrorKind_ERROR_KIND_NODE_FULL, wire.ErrorKind_ERROR_KIND_NODE_PRESSURED, wire.ErrorKind_ERROR_KIND_CELL_OVERLOADED}
	swapped = []wire.ErrorKind{wire.ErrorKind_ERROR_KIND_NOT_FOUND, wire.ErrorKind_ERROR_KIND_STALE_EPOCH}
)

func refusedFor(kind wire.ErrorKind) callqueue.Why {
	if slices.Contains(noRoom, kind) {
		return callqueue.Capacity
	}
	if slices.Contains(swapped, kind) {
		return callqueue.Swap
	}
	return callqueue.Broken
}

func (g *generation) command(ctx context.Context, m *wire.ToEngine) (*wire.FromEngine, error) {
	o, err := g.ask(ctx, m, conn.Options[*wire.FromEngine]{Line: g.line(ctx)})
	if err != nil {
		return nil, &service.Error{Kind: wire.ErrorKind_ERROR_KIND_INTERNAL, Message: err.Error()}
	}
	switch o := o.(type) {
	case conn.Answered[*wire.FromEngine]:
		return o.Reply, nil
	case conn.Refused[*wire.FromEngine]:
		return nil, o.Err
	case conn.Failed[*wire.FromEngine]:
		return nil, o.Err
	case conn.Unknown[*wire.FromEngine]:
		var abandoned *conn.AbandonedError
		switch {
		case !o.Sent && errors.Is(o.Cause, conn.ErrLineFull):
			return nil, &service.Error{Kind: wire.ErrorKind_ERROR_KIND_NODE_FULL, Message: lineFullText}
		case o.Sent && errors.As(o.Cause, &abandoned):
			return nil, context.Cause(ctx)
		}
		return nil, &service.Error{Kind: wire.ErrorKind_ERROR_KIND_RUNTIME_FAILED, Message: (&EngineError{Err: o.Cause}).Error()}
	}
	return nil, conn.ErrOf(o)
}

func (g *generation) ask(ctx context.Context, m *wire.ToEngine, options conn.Options[*wire.FromEngine]) (conn.Outcome[*wire.FromEngine], error) {
	engine, host := g.instance.Node, g.node.cells.host
	m.ReqId = host.NextRequest()
	if err := host.TrackAppWorker(engine, m.ReqId, g.app, g.id); err != nil {
		return nil, err
	}
	o := engine.AskWith(ctx, m, options)
	switch o := o.(type) {
	case conn.Unknown[*wire.FromEngine]:
		var abandoned *conn.AbandonedError
		switch {
		case !o.Sent:
			host.UntrackWorker(m.ReqId)
		case errors.As(o.Cause, &abandoned):
			g.abort(ctx, m.ReqId, abandoned.Op)
		}
	case conn.Answered[*wire.FromEngine], conn.Refused[*wire.FromEngine], conn.Failed[*wire.FromEngine]:
	}
	return o, nil
}

type outboundCore struct{ c *cells }

func (o outboundCore) WebSocketOpened(ctx context.Context, cell string, ws uint64, kind core.WebSocketKind) error {
	return o.c.handle.WebSocketOpened(ctx, cell, ws, kind)
}

func (o outboundCore) WebSocketClosed(cell string, ws uint64) { o.c.handle.WebSocketClosed(cell, ws) }

func outboundClient(to *connections, dialer *dial.Dialer, lines policyline.OriginSocket) *wsclient.Client {
	config := connect(to, wsclient.Config{Dialer: dialer})
	config.Handshake, config.WriteStall, config.Linger = outboundTimers(lines)
	return wsclient.New(config)
}

func outboundTimers(lines policyline.OriginSocket) (handshake, stall, linger time.Duration) {
	return lines.Handshake, lines.Stall, lines.Linger
}
