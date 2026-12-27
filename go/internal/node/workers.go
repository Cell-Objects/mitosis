package node

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/cellhost"
	"github.com/Cell-Objects/mitosis-go/go/internal/engine/conn"
	"github.com/Cell-Objects/mitosis-go/go/internal/engine/wire"
	callqueue "github.com/Cell-Objects/mitosis-go/go/internal/enginecalls/queue"
	"github.com/Cell-Objects/mitosis-go/go/internal/ingress"
	"github.com/Cell-Objects/mitosis-go/go/internal/ingress/assets"
	"github.com/Cell-Objects/mitosis-go/go/internal/ingress/cellcall"
	"github.com/Cell-Objects/mitosis-go/go/internal/peertunnel"
	policyoutcome "github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
	"github.com/Cell-Objects/mitosis-go/go/internal/servicebindings"
	wshub "github.com/Cell-Objects/mitosis-go/go/internal/websockets/hub"
)

type workers struct{ n *Node }

func (n *Node) running(node *conn.Node, app string, id uint64) *generation {
	slot := n.slots.ofGeneration(id)
	if slot == nil {
		return nil
	}
	g := slot.surface.generation(id)
	if g == nil || g.instance.Node != node || n.slots.dedicated() && slot.id != app {
		return nil
	}
	return g
}

func (n *Node) callerOf(r *cellhost.Request) (*generation, *script, error) {
	g := n.running(r.Node, r.App, r.Generation())
	if g == nil {
		return nil, nil, errNotServed
	}
	by := g.scripts[r.Script()]
	if r.Cell() != "" {
		by = g.classes[cellhost.ClassOf(r.Cell())]
	}
	if by == nil {
		return nil, nil, &servicebindings.Error{Kind: wire.ErrorKind_ERROR_KIND_NOT_FOUND, Message: "the call comes from no script of this application"}
	}
	return g, by, nil
}

var errNotServed = &servicebindings.Error{Kind: wire.ErrorKind_ERROR_KIND_NOT_FOUND, Message: "the caller's generation is not the one this node serves"}

func (w workers) caller(r *cellhost.Request, generation uint64) (servicebindings.Script, error) {
	g, by, err := w.n.callerOf(r)
	if err != nil {
		return nil, err
	}
	if g.id != generation {
		return nil, errNotServed
	}
	return member{g, by}, nil
}

type member struct {
	g *generation
	s *script
}

var _ servicebindings.Script = member{}

func (m member) Name() string                     { return m.s.id() }
func (m member) Services() []*wire.ServiceBinding { return m.s.worker.GetServices() }

func (m member) Sibling(name string) servicebindings.Script {
	s := m.g.scripts[name]
	if s == nil {
		return nil
	}
	return member{m.g, s}
}

func (m member) Page(request *servicebindings.Request) policyoutcome.Read[*cellcall.Response] {
	files := m.s.assets
	if files == nil || !files.AssetOnly() && wshub.WantsSocket(request.Header) {
		return policyoutcome.Absent[*cellcall.Response]{}
	}
	file, found, err := policyoutcome.Get(files.Page(request.Method, request.URL, request.Header))
	if err != nil || !found {
		return policyoutcome.FromLookup[*cellcall.Response](nil, false, err)
	}
	return policyoutcome.Found[*cellcall.Response]{Value: fileResponse(file)}
}

func (m member) Fetch(ctx context.Context, entrypoint *wire.Entrypoint, request *servicebindings.Request) (*cellcall.Response, error) {
	response, err := m.g.fetch(ctx, m.s, entrypoint, &ingress.Request{
		Method: request.Method, URL: request.URL, Header: request.Header, CF: request.CF, Body: request.Body,
	})
	var lost *EngineError
	if errors.As(err, &lost) {
		return nil, &servicebindings.Error{Kind: wire.ErrorKind_ERROR_KIND_RUNTIME_FAILED, Message: err.Error()}
	}
	return response, err
}

func (m member) Call(ctx context.Context, entrypoint *wire.Entrypoint, operation *wire.RpcOperation) ([]byte, error) {
	reply, err := m.g.command(ctx, m.s, &wire.ToEngine{Msg: &wire.ToEngine_RpcWorker{RpcWorker: &wire.RpcWorker{
		Generation: m.g.id, Tenant: m.s.worker.GetTenant(), Script: m.s.id(), Entrypoint: entrypoint, Operation: operation,
	}}})
	if err != nil {
		return nil, err
	}
	return reply.GetRpcWorkerReply().GetResult(), nil
}

func (m member) Asset(_ context.Context, request *servicebindings.Request) (*cellcall.Response, error) {
	if m.s.assets == nil {
		return nil, &servicebindings.Error{Kind: wire.ErrorKind_ERROR_KIND_NOT_FOUND, Message: "no asset resolver for script " + m.Name()}
	}
	found, err := m.s.assets.Binding(request.URL, request.Method, request.Header)
	if err != nil {
		return nil, err
	}
	return fileResponse(found), nil
}

func fileResponse(found *assets.Response) *cellcall.Response {
	response := &cellcall.Response{Status: found.Status, Header: found.Header}
	if found.Body != nil {
		response.Body = peertunnel.Body{Stream: found.Body, Length: found.Length}
	}
	return response
}

func (w workers) Deliver(
	ctx context.Context, cell string, _ uint64,
	known string,
	batch *wire.QueueMessages,
) callqueue.Delivery {
	g, refusal := w.keeps(cell, batch.GetQueue())
	if refusal != nil {
		return *refusal
	}
	consumer, settings := g.consumerOf(batch.GetQueue())
	if consumer == nil {
		return callqueue.NotRun{Err: fmt.Errorf("no Queue consumer Worker for script %s", known), Why: callqueue.Swap}
	}
	waiting, stop := context.WithTimeout(ctx, w.n.cells.settings.admissionWait)
	defer stop()
	options := conn.Options[*wire.FromEngine]{Queue: waiting}
	o, err := g.ask(ctx, consumer, &wire.ToEngine{Msg: &wire.ToEngine_QueueBatch{QueueBatch: &wire.QueueBatch{
		Generation: g.id, Tenant: consumer.worker.GetTenant(), Script: consumer.id(), Batch: batch,
	}}}, options)
	own := time.Duration(settings.GetRetryDelay()) * time.Second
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

func (w workers) keeps(cell, name string) (*generation, *callqueue.NotRun) {
	slot, err := w.n.slots.forCell(cell)
	if err != nil {
		return nil, &callqueue.NotRun{Err: err, Why: callqueue.Swap}
	}
	if cell != slot.app.QueueCell(name) {
		return nil, &callqueue.NotRun{Err: fmt.Errorf("cell %s does not keep queue %s", cell, name), Why: callqueue.Broken}
	}
	return slot.current.Load(), nil
}

func (g *generation) consumerOf(name string) (*script, *wire.QueueConsumer) {
	if g == nil {
		return nil, nil
	}
	for _, s := range g.scripts {
		for _, consumer := range s.worker.GetQueueConsumers() {
			if consumer.GetQueue() == name {
				return s, consumer
			}
		}
	}
	return nil, nil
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

func (g *generation) command(ctx context.Context, s *script, m *wire.ToEngine) (*wire.FromEngine, error) {
	o, err := g.ask(ctx, s, m, conn.Options[*wire.FromEngine]{Line: g.line(ctx)})
	if err != nil {
		return nil, &servicebindings.Error{Kind: wire.ErrorKind_ERROR_KIND_INTERNAL, Message: err.Error()}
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
			return nil, &servicebindings.Error{Kind: wire.ErrorKind_ERROR_KIND_NODE_FULL, Message: lineFullText}
		case o.Sent && errors.As(o.Cause, &abandoned):
			return nil, context.Cause(ctx)
		}
		return nil, &servicebindings.Error{Kind: wire.ErrorKind_ERROR_KIND_RUNTIME_FAILED, Message: (&EngineError{Err: o.Cause}).Error()}
	}
	return nil, conn.ErrOf(o)
}

func (g *generation) ask(ctx context.Context, s *script, m *wire.ToEngine, options conn.Options[*wire.FromEngine]) (conn.Outcome[*wire.FromEngine], error) {
	engine, host := g.instance.Node, g.node.cells.host
	m.ReqId = host.NextRequest()
	if err := host.TrackWorkerCall(engine, m.ReqId, g.callOf(ctx, s)); err != nil {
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
		if m.GetQueueBatch() != nil {
			host.WorkerAnswered(m.ReqId)
		}
	}
	return o, nil
}
