package node

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/cellhost"
	"github.com/Cell-Objects/mitosis-go/go/internal/engine/conn"
	"github.com/Cell-Objects/mitosis-go/go/internal/engine/lifecycle"
	"github.com/Cell-Objects/mitosis-go/go/internal/engine/wire"
	"github.com/Cell-Objects/mitosis-go/go/internal/enginehost"
	"github.com/Cell-Objects/mitosis-go/go/internal/ingress"
	"github.com/Cell-Objects/mitosis-go/go/internal/ingress/assets"
	"github.com/Cell-Objects/mitosis-go/go/internal/ingress/cellcall"
	"github.com/Cell-Objects/mitosis-go/go/internal/line"
	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
	"github.com/Cell-Objects/mitosis-go/go/internal/peertunnel"
	policyline "github.com/Cell-Objects/mitosis-go/go/internal/policy/line"
	policyoutcome "github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
	"github.com/Cell-Objects/mitosis-go/go/internal/trace"
	wshub "github.com/Cell-Objects/mitosis-go/go/internal/websockets/hub"
	wstunnel "github.com/Cell-Objects/mitosis-go/go/internal/websockets/tunnel"
)

const uploadBuffer = 64 << 10

type generation struct {
	app           string
	node          *Node
	instance      *enginehost.Instance
	id            uint64
	script        string
	version       string
	prefix        string
	class         string
	worker        *wire.Worker
	uploadSilence time.Duration
	assets        *assets.Resolver
}

var _ ingress.Deployment = (*generation)(nil)

func (g *generation) Assets() *assets.Resolver     { return g.assets }
func (g *generation) Release()                     {}
func (g *generation) UploadSilence() time.Duration { return g.uploadSilence }

type EngineError struct{ Err error }

func (e *EngineError) Error() string {
	return "the engine that ran this request died (" + e.Err.Error() + ")"
}
func (e *EngineError) Unwrap() error { return e.Err }

func streamCode(ctx context.Context) wire.StreamCode {
	switch cause := context.Cause(ctx); {
	case errors.Is(cause, cellcall.ErrShutdown):
		return wire.StreamCode_STREAM_CODE_SHUTTING_DOWN
	case errors.Is(cause, cellcall.ErrDisconnected):
		return wire.StreamCode_STREAM_CODE_DISCONNECTED
	}
	return wire.StreamCode_STREAM_CODE_CANCELLED
}

const inlineBody = 64 << 10

func (g *generation) Fetch(ctx context.Context, request *ingress.Request) (*cellcall.Response, error) {
	engine := g.instance.Node
	host := g.node.cells.host
	owner := conn.Owner{ReqID: host.NextRequest()}
	parking := g.node.cells.parking
	parking.Open(owner.ReqID)
	defer parking.Release(owner.ReqID)
	traceWorker(ctx, owner.ReqID, g.id)
	if err := host.TrackAppWorker(engine, owner.ReqID, g.app, g.id); err != nil {
		return nil, &EngineError{Err: err}
	}
	host.HoldGiven(owner.ReqID)
	defer host.ReleaseGiven(owner.ReqID)
	fetch := &wire.FetchWorker{
		Generation: g.id, Tenant: g.worker.GetTenant(), Script: g.script,
		Head: &wire.HttpRequestHead{Method: request.Method, Url: request.URL, Headers: wireHeaders(request.Header)},
	}
	source, length := io.Reader(request.Body.Stream), max(request.Body.Length, -1)
	streams := request.Body.Stream != nil || len(request.Body.Bytes) > inlineBody
	if streams && request.Body.Stream == nil {
		source, length = bytes.NewReader(request.Body.Bytes), int64(len(request.Body.Bytes))
	}
	var upload *conn.Upload
	switch {
	case streams:
		upload = &conn.Upload{Length: length, Name: func(handle uint64) {
			fetch.Body = &wire.Body{Kind: &wire.Body_Stream{Stream: handle}}
		}}
	case len(request.Body.Bytes) > 0:
		fetch.Body = &wire.Body{Kind: &wire.Body_Inline{Inline: request.Body.Bytes}}
	}

	var brought lifecycle.Scope
	unread := wire.StreamCode_STREAM_CODE_DISCONNECTED
	defer func() { brought.End(&conn.StreamError{Code: unread}) }()
	o := engine.AskWith(ctx, &wire.ToEngine{ReqId: owner.ReqID, Msg: &wire.ToEngine_FetchWorker{FetchWorker: fetch}}, conn.Options[*wire.FromEngine]{
		Line:   g.line(ctx),
		Upload: upload,
		Sent: func(uint64) {
			if upload != nil {
				go sendBody(ctx, upload.Stream(), source)
			}
		},
		Answer: &brought,
	})
	switch o := o.(type) {
	case conn.Answered[*wire.FromEngine]:
		unread = wire.StreamCode_STREAM_CODE_CANCELLED
		return g.response(ctx, owner, o.Reply.GetFetchWorkerReply())
	case conn.Refused[*wire.FromEngine]:
		return nil, g.failure(o.Err)
	case conn.Failed[*wire.FromEngine]:
		return nil, g.failure(o.Err)
	case conn.Unknown[*wire.FromEngine]:
		var abandoned *conn.AbandonedError
		switch {
		case !o.Sent:
			host.UntrackWorker(owner.ReqID)
			if ctx.Err() != nil {
				return nil, context.Cause(ctx)
			}
			if errors.Is(o.Cause, conn.ErrLineFull) {
				return nil, &ingress.RefusedError{Reason: lineFullText}
			}
			return nil, refusal(o.Cause)
		case errors.As(o.Cause, &abandoned):
			g.abort(ctx, owner.ReqID, abandoned.Op)
			return nil, context.Cause(ctx)
		}
		return nil, g.failure(o.Cause)
	}
	return nil, &EngineError{Err: conn.ErrOf(o)}
}

const lineFullText = "node is at its stateless request limit"

func (g *generation) line(ctx context.Context) *conn.Line {
	waited := false
	return &conn.Line{Patience: g.node.cells.settings.admissionWait, Still: func(byNumber bool) bool {
		if byNumber {
			g.node.busy.refuse(g.node.log, time.Now())
		} else if !waited {
			waited = true
			g.node.busy.waited.Add(1)
			if trace.Node.On() {
				trace.Node.Event(ctx, "node.line_wait", slog.Uint64("generation", g.id), slog.Duration("after", g.node.cells.settings.admissionWait))
			}
		}
		return !byNumber
	}}
}

type busy struct {
	refused, waited atomic.Uint64

	mu     sync.Mutex
	logged time.Time
	quiet  uint64
}

func (b *busy) refuse(log *slog.Logger, now time.Time) {
	b.refused.Add(1)
	b.mu.Lock()
	defer b.mu.Unlock()
	if !b.logged.IsZero() && now.Sub(b.logged) < time.Minute {
		b.quiet++
		return
	}
	log.Warn("the line to the engine is full; requests to the Worker are refused", "event", "worker_line_full", "not_logged", b.quiet)
	b.logged, b.quiet = now, 0
}

func (g *generation) abort(ctx context.Context, id, op uint64) {
	end := line.Of(ctx, nil)
	if end == nil {
		end = policyline.CallerGone{How: policyline.HungUp}
	}
	abort := &wire.Abort{Target: &wire.Abort_TargetOp{TargetOp: op}, End: policyline.Name(end)}
	abort.Reason, abort.DeliverToHandler = cellhost.AbortReasonOf(end)
	if abort.Reason == wire.AbortReason_ABORT_REASON_SHUTTING_DOWN {
		g.node.cells.host.WorkerStops(id)
	}
	_ = g.instance.Node.Send(context.WithoutCancel(ctx), &wire.ToEngine{Msg: &wire.ToEngine_Abort{Abort: abort}})
}

func (g *generation) failure(err error) error {
	var peer *conn.PeerError
	if !errors.As(err, &peer) {
		g.node.log.Warn("a request was lost with its engine", "event", "request_engine_lost", logline.Error(err))
		return &EngineError{Err: err}
	}
	g.node.log.Warn("a request failed in the Worker", "event", "request_failed",
		"kind", strings.ToLower(strings.TrimPrefix(peer.Kind.String(), "ERROR_KIND_")), logline.ErrorText(peer.Words()))
	switch peer.Kind {
	case wire.ErrorKind_ERROR_KIND_NODE_FULL, wire.ErrorKind_ERROR_KIND_NODE_PRESSURED, wire.ErrorKind_ERROR_KIND_CAPACITY_EXHAUSTED:
		return &ingress.RefusedError{Reason: peer.Words()}
	case wire.ErrorKind_ERROR_KIND_CELL_OVERLOADED:
		return cellcall.ErrOverloaded
	case wire.ErrorKind_ERROR_KIND_SHUTTING_DOWN:
		return cellcall.ErrShutdown
	case wire.ErrorKind_ERROR_KIND_UNSPECIFIED, wire.ErrorKind_ERROR_KIND_INTERNAL,
		wire.ErrorKind_ERROR_KIND_INVALID_ARGUMENT, wire.ErrorKind_ERROR_KIND_STALE_EPOCH,
		wire.ErrorKind_ERROR_KIND_NOT_FOUND, wire.ErrorKind_ERROR_KIND_CANCELLED,
		wire.ErrorKind_ERROR_KIND_HANDLER_FAILED, wire.ErrorKind_ERROR_KIND_BUDGET_EXCEEDED,
		wire.ErrorKind_ERROR_KIND_CPU_EXCEEDED, wire.ErrorKind_ERROR_KIND_MEMORY_EXCEEDED,
		wire.ErrorKind_ERROR_KIND_BUILD_FAILED, wire.ErrorKind_ERROR_KIND_SQLITE, wire.ErrorKind_ERROR_KIND_IO,
		wire.ErrorKind_ERROR_KIND_UNSUPPORTED, wire.ErrorKind_ERROR_KIND_GATE_REFUSED,
		wire.ErrorKind_ERROR_KIND_DURABILITY_UNPROVEN, wire.ErrorKind_ERROR_KIND_UPSTREAM,
		wire.ErrorKind_ERROR_KIND_EGRESS_DENIED, wire.ErrorKind_ERROR_KIND_NODE_UNAVAILABLE,
		wire.ErrorKind_ERROR_KIND_RESOLVE_FAILED, wire.ErrorKind_ERROR_KIND_ACQUIRE_FAILED,
		wire.ErrorKind_ERROR_KIND_RESTORE_FAILED, wire.ErrorKind_ERROR_KIND_RUNTIME_FAILED,
		wire.ErrorKind_ERROR_KIND_PUBLISH_FAILED, wire.ErrorKind_ERROR_KIND_NODE_FENCED,
		wire.ErrorKind_ERROR_KIND_PEER_INCOMPATIBLE, wire.ErrorKind_ERROR_KIND_NOT_OWNER,
		wire.ErrorKind_ERROR_KIND_DISCONNECTED, wire.ErrorKind_ERROR_KIND_SUBREQUEST_LIMIT,
		wire.ErrorKind_ERROR_KIND_NOT_BEGUN:
	}
	return errors.New(peer.Words())
}

func refusal(err error) error {
	var stream *conn.StreamError
	if errors.As(err, &stream) && stream.Code == wire.StreamCode_STREAM_CODE_LIMIT {
		return &ingress.RefusedError{Reason: "too many request bodies are in flight"}
	}
	return &EngineError{Err: err}
}

func (g *generation) response(ctx context.Context, owner conn.Owner, reply *wire.FetchWorkerReply) (_ *cellcall.Response, err error) {
	answer := reply.GetResponse()
	response := &cellcall.Response{Status: int(answer.GetHead().GetStatus()), Header: http.Header{}}
	if upgrade := answer.GetWebsocket(); upgrade != nil {
		target := upgrade.GetCell()
		if id := upgrade.GetWorkerWsId(); id != 0 {
			sockets := g.node.cells.sockets
			if err := sockets.Worker(g.instance.Node, owner.ReqID, id, g.id); err != nil {
				return nil, fmt.Errorf("the Worker's own WebSocket: %w", err)
			}
			if g.superseded() {
				sockets.Replaced(func(generation uint64) bool { return generation == g.id }, g.node.cells.settings.deployMaxAge())
			}
			response.WebSocket = &wshub.Socket{ID: id}
		} else if tunnel := target.GetTunnel(); tunnel != 0 {
			stream, cancel, ok := g.node.cells.parking.Claim(owner.ReqID, tunnel)
			if !ok {
				return nil, errors.New("the Worker answered with a WebSocket that no cell of this node announced")
			}
			response.Upgraded = wstunnel.Ending(stream, cancel)
		} else {
			if target == nil || !g.node.cells.host.MayAnswerWith(owner.ReqID, target.GetId(), target.GetScope(), g.app) {
				return nil, errors.New("the Worker answered with a WebSocket that its calls did not get")
			}
			hibernatable, taken := g.node.cells.sockets.Take(target.GetId(), target.GetScope())
			if !taken {
				return nil, errors.New("the Worker answered with a WebSocket that no cell of this node announced")
			}
			socket := wshub.Socket{ID: target.GetId(), Cell: target.GetScope(), Hibernatable: hibernatable}
			response.WebSocket = &socket
			defer func() {
				if err != nil {
					g.node.cells.sockets.Untake(socket.ID, socket.Cell)
				}
			}()
		}
	}
	for _, header := range answer.GetHead().GetHeaders() {
		name := http.CanonicalHeaderKey(header.GetName())
		response.Header[name] = append(response.Header[name], string(header.GetValue()))
	}
	switch body := answer.GetBody().GetKind().(type) {
	case *wire.Body_Inline:
		response.Body = peertunnel.Body{Bytes: body.Inline}
	case *wire.Body_Stream:
		stream, err := g.instance.Node.Claim(body.Stream, owner)
		if err != nil {
			response.Close()
			return nil, &EngineError{Err: fmt.Errorf("the response body: %w", err)}
		}
		response.Body = peertunnel.Body{Stream: &engineBody{ctx: ctx, host: g.node.cells.host, request: owner.ReqID, stream: stream}, Length: -1}
	case nil:
	default:
		response.Close()
		return nil, &EngineError{Err: fmt.Errorf("the response body is of a kind this node does not know: %T", body)}
	}
	return response, nil
}

func (g *generation) superseded() bool {
	for _, slot := range g.node.cells.slots.ordered {
		if slot.id == g.app {
			current := slot.current.Load()
			return current != nil && current != g
		}
	}
	return false
}

func wireHeaders(header http.Header) []*wire.Header {
	headers := make([]*wire.Header, 0, len(header))
	for name, values := range header {
		for _, value := range values {
			headers = append(headers, &wire.Header{Name: strings.ToLower(name), Value: []byte(value)})
		}
	}
	return headers
}

func sendBody(ctx context.Context, to *conn.SendStream, from io.Reader) {
	demand := line.DemandOf(from)
	if demand != nil {
		to.OnReaderWaits(demand.ReaderWaits)
	}
	buffer := make([]byte, uploadBuffer)
	for {
		n, readErr := from.Read(buffer)
		if n > 0 {
			demand.Sending(n)
			if _, err := to.Write(ctx, buffer[:n]); err != nil {
				to.Reset(streamCode(ctx), "the request ended")
				return
			}
		}
		switch {
		case policyoutcome.Ended(readErr):
			_ = to.End()
			return
		case readErr != nil:
			to.Reset(streamCode(ctx), "the upload did not arrive")
			return
		}
	}
}

type engineBody struct {
	ctx     context.Context
	host    *cellhost.Host
	request uint64
	stream  *conn.RecvStream

	mu     sync.Mutex
	chunk  *conn.Chunk
	rest   []byte
	closed bool
}

func (b *engineBody) Read(p []byte) (int, error) {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return 0, http.ErrBodyReadAfterClose
	}
	if len(b.rest) == 0 {
		if b.chunk != nil {
			b.chunk.Release()
			b.chunk = nil
		}
		b.mu.Unlock()
		chunk, err := b.stream.Next(context.Background())
		if err != nil {
			return 0, err
		}
		b.mu.Lock()
		if b.closed {
			b.mu.Unlock()
			chunk.Release()
			return 0, http.ErrBodyReadAfterClose
		}
		b.chunk, b.rest = chunk, chunk.Data
	}
	n := copy(p, b.rest)
	b.rest = b.rest[n:]
	b.mu.Unlock()
	return n, nil
}

func (b *engineBody) Close() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return nil
	}
	b.closed = true
	if b.chunk != nil {
		b.chunk.Release()
		b.chunk, b.rest = nil, nil
	}
	if errors.Is(context.Cause(b.ctx), cellcall.ErrShutdown) {
		b.host.WorkerStops(b.request)
	}
	b.stream.Cancel(streamCode(b.ctx))
	return nil
}
