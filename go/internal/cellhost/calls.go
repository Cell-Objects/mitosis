package cellhost

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/Cell-Objects/mitosis-go/go/internal/actor"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
	"github.com/Cell-Objects/mitosis-go/go/internal/engine/conn"
	"github.com/Cell-Objects/mitosis-go/go/internal/engine/lifecycle"
	"github.com/Cell-Objects/mitosis-go/go/internal/engine/wire"
	"github.com/Cell-Objects/mitosis-go/go/internal/line"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
	wstunnel "github.com/Cell-Objects/mitosis-go/go/internal/websockets/tunnel"
)

const uploadBuffer = 64 << 10

type Origin struct {
	Order        *wire.CallOrder
	Parent       *wire.TraceContext
	DeliverAbort bool
}

type Fetch struct {
	Cell       string
	Client     actor.ClientRequestID
	Name       string
	Method     string
	URL        string
	Header     http.Header
	Body       []byte
	BodyStream io.ReadCloser
	BodyLength int64
	Origin     Origin
}

type Response struct {
	Status    int
	Header    http.Header
	Body      []byte
	WebSocket *wire.WsUpgrade
	Upgraded  net.Conn
}

const RPCInline = 1 << 20

type RPCResult struct {
	Value  []byte
	Length int64
}

type RPC struct {
	Cell       string
	Client     actor.ClientRequestID
	Name       string
	Method     string
	Args       []byte
	ArgsStream io.ReadCloser
	ArgsLength int64
	JSON       bool
	Origin     Origin
}

func (h *Host) admitLocked(c *cell, node *conn.Node, id uint64) *request {
	r := &request{id: id, cell: c, node: node, chain: Chain{Running: new(atomic.Int32)}}
	h.requests[id] = r
	h.given[id] = &givenSockets{keys: 1}
	if c != nil {
		c.requests[id] = r
	}
	if parking := h.opts.Parking; parking != nil {
		parking.Open(id)
		r.ends = append(r.ends, func(bool) { parking.Release(id) })
	}
	return r
}

var errNoTunnel = errors.New("the cell answered with a WebSocket of another node that its request did not get")

func (h *Host) tunnelOf(r *request, upgrade *wire.WsUpgrade) (net.Conn, bool) {
	tunnel := upgrade.GetCell().GetTunnel()
	if tunnel == 0 || h.opts.Parking == nil {
		return nil, false
	}
	stream, cancel, ok := h.opts.Parking.Claim(r.id, tunnel)
	if !ok {
		return nil, false
	}
	return wstunnel.Ending(stream, cancel), true
}

func (h *Host) TrackWorker(node *conn.Node, id uint64) error {
	return h.TrackWorkerCall(node, id, WorkerCall{})
}

type WorkerCall struct {
	App        string
	Generation uint64
	Script     string
	Chain      Chain
}

func (h *Host) TrackWorkerCall(node *conn.Node, id uint64, call WorkerCall) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.requests[id] != nil {
		return fmt.Errorf("request id %d is in use", id)
	}
	r := h.admitLocked(nil, node, id)
	r.call = call
	if call.Chain.Running != nil {
		r.chain = call.Chain
	}
	return nil
}

func (h *Host) UntrackWorker(id uint64) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if r := h.requests[id]; r != nil && r.cell == nil {
		h.dropLocked(r)
	}
}

func (h *Host) WorkerStops(id uint64) { h.leaves(id) }

func (h *Host) WorkerAnswered(id uint64) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if r := h.requests[id]; r != nil {
		r.answered = true
	}
}

func (h *Host) leaves(id uint64) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if r := h.requests[id]; r != nil {
		r.leaving = true
	}
}

var errForeignSocket = errors.New("the cell answered with a WebSocket that it does not hold")

func (h *Host) socketOf(c *cell, r *request, upgrade *wire.WsUpgrade) (actor.AcceptedSocket, bool) {
	var socket actor.AcceptedSocket
	switch kind := upgrade.GetKind().(type) {
	case *wire.WsUpgrade_Cell:
		if kind.Cell.GetTunnel() != 0 {
			return socket, false
		}
		socket = actor.AcceptedSocket{Cell: kind.Cell.GetScope(), ID: kind.Cell.GetId()}
	case *wire.WsUpgrade_WorkerWsId:
		socket = actor.AcceptedSocket{Cell: c.name, ID: kind.WorkerWsId}
	default:
		return socket, false
	}
	h.mu.Lock()
	given := h.givenLocked(r.id, socket.ID, socket.Cell)
	h.mu.Unlock()
	if !given && socket.Cell != c.name {
		return socket, false
	}
	hibernatable, announced := h.opts.Announced(socket.ID, socket.Cell)
	socket.Hibernatable = hibernatable
	return socket, announced
}

func (h *Host) begin(ctx context.Context, name string, client actor.ClientRequestID) (*cell, *request, error) {
	id := uint64(client)
	if id == 0 {
		id = h.NextRequest()
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	c := h.cells[name]
	switch {
	case c == nil || c.phase != phasePublished:
		return nil, nil, fmt.Errorf("%w: %s", ErrNotResident, name)
	case h.requests[id] != nil:
		return nil, nil, fmt.Errorf("request id %d is in use", id)
	}
	r := h.admitLocked(c, c.node, id)
	r.unsent = true
	r.chain = ChainOf(ctx)
	if cut := actor.Cut(ctx); cut != nil {
		h.dropLocked(r)
		traceAbort(r, "not_begun", cut)
		return nil, nil, cut
	}
	return c, r, nil
}

type turn struct {
	failure  error
	sampled  bool
	write    option.Opt[uint64]
	observed option.Opt[uint64]
}

func (h *Host) settle(r *request, failure *wire.Error, positions *wire.GatePositions) (turn, error) {
	err := conn.ErrorOf(failure)
	if kind, refused := KindOf(err); refused && positions == nil {
		switch {
		case wire.NotAdmitted(kind):
			traceSettle(r, "not-admitted", failure, nil)
			return turn{failure: err}, nil
		case kind == wire.ErrorKind_ERROR_KIND_CANCELLED, kind == wire.ErrorKind_ERROR_KIND_DISCONNECTED, kind == wire.ErrorKind_ERROR_KIND_SHUTTING_DOWN:
			traceSettle(r, "stopped", failure, nil)
			return turn{failure: &conn.PeerError{Kind: kind, Message: "the request was stopped"}}, nil
		}
	}
	if positions == nil {
		if err != nil {
			traceSettle(r, "ungated", failure, nil)
			return turn{failure: err}, nil
		}
		traceSettle(r, "withheld", nil, nil)
		return turn{}, &UnsampledError{Kind: wire.ErrorKind_ERROR_KIND_INTERNAL}
	}
	traceSettle(r, "gated", failure, positions)
	t := turn{failure: err, sampled: true}
	t.write, t.observed = positionsOf(positions)
	return t, nil
}

func (h *Host) run(ctx context.Context, c *cell, r *request, m *wire.ToEngine, brought *lifecycle.Scope, uploads []*conn.Upload, body *source) (*wire.FromEngine, error) {
	m.Cell, m.Epoch, m.ReqId = c.name, c.epoch, r.id
	traceSend(ctx, m)
	waiting, release := actor.UntilCut(ctx)
	defer release()
	sent := func(uint64) {
		release()
		h.mu.Lock()
		r.unsent = false
		reason, aborted := r.abort.Get()
		h.mu.Unlock()
		if aborted {
			traceAbort(r, "sent_behind", nil)
			h.sendAbort(c.node, c.name, c.epoch, &wire.Abort{Target: &wire.Abort_TargetReqId{TargetReqId: r.id}}, reason)
		}
		for _, upload := range uploads {
			h.feed(ctx, upload.Stream(), body)
		}
	}
	outcome := c.node.AskWith(ctx, m, conn.Options[*wire.FromEngine]{
		Queue: waiting, Cut: func() error { return actor.Cut(ctx) }, Uploads: uploads, Sent: sent, Answer: brought,
		Late: func(o conn.Outcome[*wire.FromEngine]) { h.saved(c, lateAnswer(o), "late-answer") },
	})
	reply, left, err := h.requestReply(ctx, waiting, r, outcome)
	if never, ok := neverRan(outcome, err); ok {
		where := "never_sent"
		if reply != nil {
			where = "never_begun"
		}
		reply, err = nil, never
		traceAbort(r, where, err)
	}
	if left {
		h.AbortRequest(actor.ClientRequestID(r.id), reasonOf(ctx))
	}
	return reply, err
}

func lateAnswer(o conn.Outcome[*wire.FromEngine]) *wire.GatePositions {
	reply, err := conn.SaidOf(o)
	if err != nil {
		return nil
	}
	switch {
	case reply.GetFetchCellReply() != nil:
		return reply.GetFetchCellReply().GetPositions()
	case reply.GetRpcCellReply() != nil:
		return reply.GetRpcCellReply().GetPositions()
	case reply.GetFireAlarmReply() != nil:
		return reply.GetFireAlarmReply().GetPositions()
	}
	return nil
}

func neverRan(o conn.Outcome[*wire.FromEngine], err error) (actor.NotRunError, bool) {
	switch o := o.(type) {
	case gotNothing:
		var stop actor.StopError
		if !o.Sent && errors.As(err, &stop) {
			return actor.NotRunError{Stop: stop}, true
		}
	case gotRefusal:
		if o.Err.Kind == wire.ErrorKind_ERROR_KIND_NOT_BEGUN {
			return actor.NotRunError{Stop: actor.StopError{Reason: actor.CancelStopping}}, true
		}
	case gotAnswer, gotFailure:
	}
	return actor.NotRunError{}, false
}

type arrival struct {
	streams lifecycle.Scope
	unread  wire.StreamCode
	body    *conn.RecvStream
	err     error
}

func (a *arrival) take(node *conn.Node, handle uint64, owner conn.Owner) {
	a.unread = wire.StreamCode_STREAM_CODE_CLOSED
	a.body, a.err = node.Claim(handle, owner)
}

func (a *arrival) passOn() (*conn.RecvStream, error) {
	body := a.body
	a.body = nil
	return body, a.err
}

func (a *arrival) end() {
	if a.body != nil {
		a.body.Cancel(a.unread)
	}
	a.streams.End(&conn.StreamError{Code: a.unread})
}

func (h *Host) Fetch(ctx context.Context, f *Fetch) (actor.Answer[*Response], error) {
	body := newSource(f.BodyStream)
	answer, err := h.fetch(ctx, f, body)
	body.settle(err)
	return answer, err
}

func (h *Host) fetch(ctx context.Context, f *Fetch, source *source) (_ actor.Answer[*Response], err error) {
	var answer actor.Answer[*Response]
	c, r, err := h.begin(ctx, f.Cell, f.Client)
	if err != nil {
		return answer, err
	}
	owner := conn.Owner{Cell: c.name, Epoch: c.epoch, ReqID: r.id}
	if parking := h.opts.Parking; parking != nil {
		parking.Open(r.id)
		defer parking.Release(r.id)
	}
	h.HoldGiven(r.id)
	defer h.ReleaseGiven(r.id)
	fetch := &wire.FetchCell{
		Head:   &wire.HttpRequestHead{Method: f.Method, Url: f.URL, Headers: wireHeaders(f.Header)},
		Order:  f.Origin.Order,
		Parent: f.Origin.Parent,
	}
	if f.Name != "" {
		fetch.Name = &f.Name
	}
	var uploads []*conn.Upload
	switch {
	case f.BodyStream != nil:
		uploads = []*conn.Upload{{Length: max(f.BodyLength, -1), Name: func(handle uint64) {
			fetch.Body = &wire.Body{Kind: &wire.Body_Stream{Stream: handle}}
		}}}
	case len(f.Body) > 0:
		fetch.Body = &wire.Body{Kind: &wire.Body_Inline{Inline: f.Body}}
	}
	came := arrival{unread: wire.StreamCode_STREAM_CODE_DISCONNECTED}
	defer came.end()
	reply, err := h.run(ctx, c, r, &wire.ToEngine{Msg: &wire.ToEngine_FetchCell{FetchCell: fetch}}, &came.streams, uploads, source)
	if err != nil {
		return answer, err
	}
	result := reply.GetFetchCellReply()
	came.take(c.node, result.GetResponse().GetBody().GetStream(), owner)
	if err := h.awaitHolds(ctx, r, result.GetError(), true); err != nil {
		h.saved(c, result.GetPositions(), "no-alarm-note")
		return answer, err
	}
	t, err := h.settle(r, result.GetError(), result.GetPositions())
	if err != nil {
		came.unread = wire.StreamCode_STREAM_CODE_GATE_REFUSED
		return answer, err
	}
	answer.Sampled, answer.Write, answer.Observed, answer.Epoch = t.sampled, t.write, t.observed, c.epoch
	if t.failure != nil {
		return answer, t.failure
	}
	response := &Response{
		Status: int(result.GetResponse().GetHead().GetStatus()), Header: httpHeaders(result.GetResponse().GetHead().GetHeaders()),
		WebSocket: result.GetResponse().GetWebsocket(),
	}
	switch {
	case response.WebSocket.GetCell().GetTunnel() != 0:
		upgraded, ok := h.tunnelOf(r, response.WebSocket)
		if !ok {
			return answer, errNoTunnel
		}
		response.Upgraded = upgraded
		defer func() {
			if err != nil {
				_ = upgraded.Close()
				response.Upgraded = nil
			}
		}()
	case response.WebSocket != nil:
		socket, ok := h.socketOf(c, r, response.WebSocket)
		if !ok {
			return answer, errForeignSocket
		}
		answer.Socket = option.Some(socket)
	}
	answer.Value = response
	switch body := result.GetResponse().GetBody().GetKind().(type) {
	case *wire.Body_Inline:
		response.Body = body.Inline
	case *wire.Body_Stream:
		stream, err := came.passOn()
		if err != nil {
			return answer, fmt.Errorf("the response body: %w", err)
		}
		answer.Body = &responseBody{host: h, cell: c, request: owner.ReqID, stream: stream}
	case nil:
	default:
		return answer, fmt.Errorf("the response body is of no kind this node knows: %T", body)
	}
	return answer, nil
}

func (h *Host) RPC(ctx context.Context, call *RPC) (actor.Answer[RPCResult], error) {
	args := newSource(call.ArgsStream)
	answer, err := h.rpc(ctx, call, args)
	args.settle(err)
	return answer, err
}

func (h *Host) rpc(ctx context.Context, call *RPC, args *source) (actor.Answer[RPCResult], error) {
	var answer actor.Answer[RPCResult]
	c, r, err := h.begin(ctx, call.Cell, call.Client)
	if err != nil {
		return answer, err
	}
	owner := conn.Owner{Cell: c.name, Epoch: c.epoch, ReqID: r.id}
	rpc := &wire.RpcCell{Method: call.Method, Args: &wire.RpcData{Kind: &wire.RpcData_V8{V8: call.Args}}, Order: call.Origin.Order}
	length := call.ArgsLength
	if args == nil && !call.JSON && len(call.Args) > RPCInline {
		args, length = newSource(io.NopCloser(bytes.NewReader(call.Args))), int64(len(call.Args))
	}
	var uploads []*conn.Upload
	switch {
	case call.JSON && args != nil:
		h.drop(r)
		return answer, errors.New("the RPC arguments: JSON arguments do not stream")
	case call.JSON:
		rpc.Args.Kind = &wire.RpcData_Json{Json: string(call.Args)}
	case args != nil:
		uploads = []*conn.Upload{{Length: max(length, -1), Name: func(handle uint64) {
			rpc.Args.Kind = &wire.RpcData_V8Stream{V8Stream: handle}
		}}}
	}
	if call.Name != "" {
		rpc.Name = &call.Name
	}
	came := arrival{unread: wire.StreamCode_STREAM_CODE_DISCONNECTED}
	defer came.end()
	reply, err := h.run(ctx, c, r, &wire.ToEngine{Msg: &wire.ToEngine_RpcCell{RpcCell: rpc}}, &came.streams, uploads, args)
	if err != nil {
		return answer, err
	}
	result := reply.GetRpcCellReply()
	came.take(c.node, result.GetData().GetV8Stream(), owner)
	if err := h.awaitHolds(ctx, r, result.GetError(), true); err != nil {
		h.saved(c, result.GetPositions(), "no-alarm-note")
		return answer, err
	}
	t, err := h.settle(r, result.GetError(), result.GetPositions())
	if err != nil {
		came.unread = wire.StreamCode_STREAM_CODE_GATE_REFUSED
		return answer, err
	}
	answer.Sampled, answer.Write, answer.Observed, answer.Epoch = t.sampled, t.write, t.observed, c.epoch
	if t.failure != nil {
		return answer, t.failure
	}
	switch data := result.GetData().GetKind().(type) {
	case *wire.RpcData_Json:
		answer.Value.Value = []byte(data.Json)
	case *wire.RpcData_V8:
		answer.Value.Value = data.V8
	case *wire.RpcData_V8Stream:
		stream, err := came.passOn()
		if err != nil {
			return answer, fmt.Errorf("the RPC result: %w", err)
		}
		answer.Body = &responseBody{host: h, cell: c, request: owner.ReqID, stream: stream}
		answer.Value.Length = stream.Length()
	default:
		return answer, fmt.Errorf("the RPC result is of no kind this node knows: %T", data)
	}
	return answer, nil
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

func httpHeaders(headers []*wire.Header) http.Header {
	header := make(http.Header, len(headers))
	for _, h := range headers {
		name := http.CanonicalHeaderKey(h.GetName())
		header[name] = append(header[name], string(h.GetValue()))
	}
	return header
}

type source struct {
	from io.ReadCloser
	fed  bool
}

func newSource(from io.ReadCloser) *source {
	if from == nil {
		return nil
	}
	return &source{from: from}
}

func (s *source) settle(err error) {
	if s == nil || s.fed || errors.As(err, new(actor.NotRunError)) {
		return
	}
	_ = s.from.Close()
}

func (h *Host) feed(ctx context.Context, to *conn.SendStream, s *source) {
	s.fed = true
	h.work.Go(func() { h.upload(ctx, to, s.from) })
}

func (h *Host) upload(ctx context.Context, to *conn.SendStream, from io.ReadCloser) {
	sending, stop := context.WithCancel(ctx)
	defer stop()
	h.work.Go(func() {
		select {
		case <-to.Gone():
		case <-sending.Done():
		}
		stop()
		_ = from.Close()
	})
	code := func() wire.StreamCode {
		if ctx.Err() != nil {
			return streamCode(reasonOf(ctx))
		}
		return wire.StreamCode_STREAM_CODE_UPSTREAM
	}
	if to.Taken(sending) != nil {
		to.Reset(code(), "the request ended")
		return
	}
	demand := line.DemandOf(from)
	if demand != nil {
		to.OnReaderWaits(demand.ReaderWaits)
	}
	buffer := make([]byte, uploadBuffer)
	for {
		n, readErr := from.Read(buffer)
		if n > 0 {
			demand.Sending(n)
			if _, err := to.Write(sending, buffer[:n]); err != nil {
				to.Reset(code(), "the request ended")
				return
			}
		}
		switch {
		case outcome.Ended(readErr) && sending.Err() == nil:
			_ = to.End()
			return
		case readErr != nil:
			to.Reset(code(), "the request body did not arrive")
			return
		}
	}
}

type responseBody struct {
	host    *Host
	cell    *cell
	request uint64
	stream  *conn.RecvStream

	mu     sync.Mutex
	chunk  *conn.Chunk
	closed bool
}

var errBodyClosed = errors.New("the response body was closed")

func (b *responseBody) Next(ctx context.Context) ([]byte, error) {
	for {
		b.mu.Lock()
		if b.closed {
			b.mu.Unlock()
			return nil, errBodyClosed
		}
		if b.chunk != nil {
			b.chunk.Release()
			b.chunk = nil
		}
		b.mu.Unlock()
		chunk, err := b.stream.Next(ctx)
		if err != nil {
			return nil, err
		}
		if chunk.Ticket != nil {
			if err := b.hold(ctx, chunk.Ticket); err != nil {
				chunk.Release()
				b.stream.Cancel(wire.StreamCode_STREAM_CODE_GATE_REFUSED)
				return nil, err
			}
		}
		if len(chunk.Data) == 0 {
			chunk.Release()
			continue
		}
		b.mu.Lock()
		if b.closed {
			b.mu.Unlock()
			chunk.Release()
			return nil, errBodyClosed
		}
		b.chunk = chunk
		b.mu.Unlock()
		return chunk.Data, nil
	}
}

func (b *responseBody) hold(ctx context.Context, ticket *wire.Ticket) error {
	held, err := b.host.ticket(b.cell, ticket)
	if err != nil {
		return err
	}
	return b.host.opts.Gate(ctx, b.cell.name, held)
}

func (b *responseBody) Close(reason actor.CancelReason) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return
	}
	b.closed = true
	if b.chunk != nil {
		b.chunk.Release()
		b.chunk = nil
	}
	if reason == actor.CancelStopping {
		b.host.leaves(b.request)
	}
	b.stream.Cancel(streamCode(reason))
}
