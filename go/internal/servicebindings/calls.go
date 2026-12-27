package servicebindings

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"sync"
	"sync/atomic"

	"github.com/Cell-Objects/mitosis-go/go/internal/cellhost"
	"github.com/Cell-Objects/mitosis-go/go/internal/engine/conn"
	"github.com/Cell-Objects/mitosis-go/go/internal/engine/wire"
	"github.com/Cell-Objects/mitosis-go/go/internal/enginecalls/body"
	"github.com/Cell-Objects/mitosis-go/go/internal/enginecalls/hold"
	"github.com/Cell-Objects/mitosis-go/go/internal/ingress/cellcall"
	"github.com/Cell-Objects/mitosis-go/go/internal/peertunnel"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/parts"
	wshub "github.com/Cell-Objects/mitosis-go/go/internal/websockets/hub"
)

type Request struct {
	Method string
	URL    string
	Header http.Header
	CF     string
	Body   peertunnel.Body
}

type Error struct {
	Kind    wire.ErrorKind
	Message string
}

func (e *Error) Error() string { return e.Message }

type Options struct {
	Caller  func(r *cellhost.Request, generation uint64) (Script, error) `required:"says which script made a call"`
	Gate    hold.Gate                                                    `required:"holds the call until the caller's saves are safe"`
	Sockets Sockets                                                      `required:"lets go of a WebSocket a service binding does not carry"`
}

type Sockets interface {
	Reject(ctx context.Context, s wshub.Socket, reason string)
	Untake(id uint64, cell string)
}

func Register(host *cellhost.Host, options Options) (calls, assets func() int) {
	parts.Must(options)
	h := &handler{Options: options}
	host.HandleRequests(cellhost.KindSvcCall, counted(&h.calls, h.call))
	host.HandleRequests(cellhost.KindSvcRpc, counted(&h.calls, h.rpc))
	host.HandleRequests(cellhost.KindAssetCall, counted(&h.assets, h.asset))
	return func() int { return int(h.calls.Load()) }, func() int { return int(h.assets.Load()) }
}

const errSocketThroughBinding = "a WebSocket through a service binding"

type handler struct {
	Options
	calls, assets atomic.Int64
}

func counted(busy *atomic.Int64, serve func(ctx context.Context, r *cellhost.Request, answered func())) cellhost.RequestFunc {
	return func(ctx context.Context, r *cellhost.Request) {
		busy.Add(1)
		answered := sync.OnceFunc(func() { busy.Add(-1) })
		defer answered()
		serve(ctx, r, answered)
	}
}

func causeOf(ctx context.Context, r *cellhost.Request) error {
	if r.CallerLeft() {
		return cellcall.ErrShutdown
	}
	var aborted *conn.AbortedError
	if errors.As(context.Cause(ctx), &aborted) && aborted.Reason != wire.AbortReason_ABORT_REASON_DISCONNECTED {
		if aborted.Reason == wire.AbortReason_ABORT_REASON_SHUTTING_DOWN {
			return cellcall.ErrShutdown
		}
		return cellcall.ErrAborted
	}
	return cellcall.ErrDisconnected
}

func calling(ctx context.Context, r *cellhost.Request) (call context.Context, cancel context.CancelCauseFunc, follow func() bool) {
	call, cancel = context.WithCancelCause(context.WithoutCancel(ctx))
	return call, cancel, context.AfterFunc(ctx, func() { cancel(causeOf(ctx, r)) })
}

func uploadCode(cause error) wire.StreamCode {
	switch {
	case cause == nil:
		return wire.StreamCode_STREAM_CODE_FINISHED
	case errors.Is(cause, cellcall.ErrAborted):
		return wire.StreamCode_STREAM_CODE_CANCELLED
	case errors.Is(cause, cellcall.ErrShutdown):
		return wire.StreamCode_STREAM_CODE_SHUTTING_DOWN
	}
	return wire.StreamCode_STREAM_CODE_DISCONNECTED
}

func (h *handler) call(ctx context.Context, r *cellhost.Request, answered func()) {
	m := r.Message.GetSvcCall()
	reply := func(response *wire.HttpResponse, fault *wire.Error, uploads ...*conn.Upload) error {
		return r.Reply(&wire.ToEngine{Msg: &wire.ToEngine_SvcCallReply{SvcCallReply: &wire.SvcCallReply{Error: fault, Response: response}}}, uploads...)
	}
	sent, _, err := outcome.Get(body.Claim(r, m.GetBody()))
	if err != nil {
		_ = reply(nil, &wire.Error{Kind: wire.ErrorKind_ERROR_KIND_INVALID_ARGUMENT, Message: err.Error()})
		return
	}
	if ticket := m.GetTicket(); ticket != nil {
		if fault := hold.Check(ctx, h.Gate, r, ticket); fault != nil {
			sent.Refuse()
			_ = reply(nil, fault)
			return
		}
	}
	h.respond(ctx, r, m.GetHead(), sent, reply, answered, func(ctx context.Context, request *Request) (*cellcall.Response, error) {
		caller, err := h.Caller(r, m.GetGeneration())
		if err != nil {
			return nil, err
		}
		script, entrypoint, err := target(caller, m.GetTarget())
		if err != nil {
			return nil, err
		}
		if entrypoint.GetName() == defaultExport && script.Name() != caller.Name() {
			response, found, err := outcome.Get(script.Page(request))
			if err != nil {
				return nil, err
			}
			if found {
				if request.Body.Stream != nil {
					_ = request.Body.Stream.Close()
				}
				return response, nil
			}
		}
		called, done, err := nest(ctx)
		if err != nil {
			return nil, err
		}
		defer done()
		request.CF = m.GetCfJson()
		return script.Fetch(called, entrypoint, request)
	})
}

func (h *handler) asset(ctx context.Context, r *cellhost.Request, answered func()) {
	m := r.Message.GetAssetCall()
	reply := func(response *wire.HttpResponse, fault *wire.Error, uploads ...*conn.Upload) error {
		return r.Reply(&wire.ToEngine{Msg: &wire.ToEngine_AssetCallReply{AssetCallReply: &wire.AssetCallReply{Error: fault, Response: response}}}, uploads...)
	}
	h.respond(ctx, r, m.GetHead(), body.Claimed{}, reply, answered, func(ctx context.Context, request *Request) (*cellcall.Response, error) {
		caller, err := h.Caller(r, m.GetGeneration())
		if err != nil {
			return nil, err
		}
		return caller.Asset(ctx, request)
	})
}

func (h *handler) respond(ctx context.Context, r *cellhost.Request, head *wire.HttpRequestHead, sent body.Claimed,
	reply func(*wire.HttpResponse, *wire.Error, ...*conn.Upload) error, answered func(), perform func(context.Context, *Request) (*cellcall.Response, error)) {
	call, cancel, follow := calling(ctx, r)
	defer cancel(nil)
	defer follow()
	request := requestOf(call, head, sent)
	response, err := perform(call, request)
	if err != nil {
		if request.Body.Stream != nil {
			_ = request.Body.Stream.Close()
		}
		follow()
		_ = reply(nil, failure(call, r, err))
		return
	}
	answer, sending, fault := h.answerOf(call, r, response)
	follow()
	if fault != nil {
		_ = reply(nil, fault)
		return
	}
	answered()
	if err := reply(answer, nil, sending.Uploads...); err != nil {
		cancel(cellcall.ErrDisconnected)
		sending.Abandon()
		return
	}
	sending.Pump(call, func(gone error) { cancel(readerGone(r, gone)) }, func(err error) wire.StreamCode { return resetCode(call, err) })
}

func requestOf(call context.Context, head *wire.HttpRequestHead, sent body.Claimed) *Request {
	request := &Request{Method: head.GetMethod(), URL: head.GetUrl(), Header: body.Headers(head.GetHeaders()), Body: peertunnel.Body{Bytes: sent.Inline}}
	if stream := sent.Stream; stream != nil {
		request.Body = peertunnel.Body{Stream: body.NewReader(call, stream, uploadCode), Length: stream.Length()}
	}
	return request
}

func (h *handler) answerOf(call context.Context, r *cellhost.Request, response *cellcall.Response) (answer *wire.HttpResponse, sending *body.Sending, fault *wire.Error) {
	if response.Upgraded != nil || response.WebSocket != nil && response.WebSocket.Cell == "" {
		if socket := response.WebSocket; socket != nil {
			h.Sockets.Reject(context.WithoutCancel(call), *socket, errSocketThroughBinding)
		}
		response.Close()
		return nil, nil, &wire.Error{Kind: wire.ErrorKind_ERROR_KIND_UNSUPPORTED, Message: errSocketThroughBinding}
	}
	if socket := response.WebSocket; socket != nil {
		h.Sockets.Untake(socket.ID, socket.Cell)
	}
	length := response.Body.Length
	if length == 0 {
		length = -1
	}
	sending = body.Prepare(body.Out{Bytes: response.Body.Bytes, Stream: response.Body.Stream, Length: length})
	answer = &wire.HttpResponse{
		Head: &wire.HttpResponseHead{Status: uint32(response.Status), Headers: body.WireHeaders(response.Header)}, Body: sending.Body,
	}
	if socket := response.WebSocket; socket != nil {
		answer.Websocket = &wire.WsUpgrade{Kind: &wire.WsUpgrade_Cell{Cell: &wire.WsTarget{
			Id: socket.ID, Scope: socket.Cell, Hibernatable: socket.Hibernatable,
		}}}
		r.GiveSocket(socket.ID, socket.Cell)
	}
	return answer, sending, nil
}

func readerGone(r *cellhost.Request, gone error) error {
	switch {
	case r.CallerLeft():
		return cellcall.ErrShutdown
	case body.Cancelled(gone, wire.StreamCode_STREAM_CODE_CANCELLED):
		return cellcall.ErrAborted
	}
	return cellcall.ErrDisconnected
}

func resetCode(call context.Context, err error) wire.StreamCode {
	switch cause := context.Cause(call); {
	case errors.Is(err, cellcall.ErrShutdown), errors.Is(cause, cellcall.ErrShutdown):
		return wire.StreamCode_STREAM_CODE_SHUTTING_DOWN
	case errors.Is(cause, cellcall.ErrAborted):
		return wire.StreamCode_STREAM_CODE_CANCELLED
	case cause != nil:
		return wire.StreamCode_STREAM_CODE_DISCONNECTED
	}
	return wire.StreamCode_STREAM_CODE_UPSTREAM
}

func (h *handler) rpc(ctx context.Context, r *cellhost.Request, _ func()) {
	m := r.Message.GetSvcRpc()
	reply := func(result []byte, fault *wire.Error) {
		_ = r.Reply(&wire.ToEngine{Msg: &wire.ToEngine_SvcRpcReply{SvcRpcReply: &wire.SvcRpcReply{Error: fault, Result: result}}})
	}
	if ticket := m.GetTicket(); ticket != nil {
		if fault := hold.Check(ctx, h.Gate, r, ticket); fault != nil {
			reply(nil, fault)
			return
		}
	}
	if m.GetOperation() == nil {
		reply(nil, &wire.Error{Kind: wire.ErrorKind_ERROR_KIND_INVALID_ARGUMENT, Message: "the RPC names no operation"})
		return
	}
	caller, err := h.Caller(r, m.GetGeneration())
	if err != nil {
		reply(nil, failure(ctx, r, err))
		return
	}
	script, entrypoint, err := target(caller, m.GetTarget())
	if err != nil {
		reply(nil, failure(ctx, r, err))
		return
	}
	called, done, err := nest(ctx)
	if err != nil {
		reply(nil, failure(ctx, r, err))
		return
	}
	defer done()
	call, cancel, follow := calling(called, r)
	defer cancel(nil)
	defer follow()
	result, err := script.Call(call, entrypoint, m.GetOperation())
	follow()
	if err != nil {
		reply(nil, failure(call, r, err))
		return
	}
	reply(result, nil)
}

func failure(call context.Context, r *cellhost.Request, err error) *wire.Error {
	fault := classify(call, err)
	traceDecision(r, "egress.service.failure", "failed", fault, slog.String("err", err.Error()))
	return fault
}

func classify(call context.Context, err error) *wire.Error {
	if cause := context.Cause(call); cause != nil {
		switch {
		case errors.Is(cause, cellcall.ErrAborted):
			return &wire.Error{Kind: wire.ErrorKind_ERROR_KIND_CANCELLED, Message: "the call was aborted"}
		case errors.Is(cause, cellcall.ErrShutdown):
			return &wire.Error{Kind: wire.ErrorKind_ERROR_KIND_SHUTTING_DOWN, Message: "the node is shutting down"}
		}
		return &wire.Error{Kind: wire.ErrorKind_ERROR_KIND_DISCONNECTED, Message: "the caller is gone"}
	}
	var named *Error
	var peer *conn.PeerError
	switch {
	case errors.As(err, &named):
		return &wire.Error{Kind: named.Kind, Message: named.Message}
	case errors.As(err, &peer):
		return &wire.Error{Kind: peer.Kind, Message: peer.Words()}
	case errors.Is(err, cellcall.ErrOverloaded):
		return &wire.Error{Kind: wire.ErrorKind_ERROR_KIND_CELL_OVERLOADED, Message: err.Error()}
	case errors.Is(err, cellcall.ErrShutdown):
		return &wire.Error{Kind: wire.ErrorKind_ERROR_KIND_SHUTTING_DOWN, Message: err.Error()}
	case errors.Is(err, cellhost.ErrEngineLost):
		return &wire.Error{Kind: wire.ErrorKind_ERROR_KIND_RUNTIME_FAILED, Message: err.Error()}
	}
	return &wire.Error{Kind: wire.ErrorKind_ERROR_KIND_INTERNAL, Message: err.Error()}
}
