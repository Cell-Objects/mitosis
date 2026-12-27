package docall

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"sync"
	"sync/atomic"
	"syscall"

	"github.com/Cell-Objects/mitosis-go/go/internal/actor"
	"github.com/Cell-Objects/mitosis-go/go/internal/cellhost"
	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/engine/conn"
	"github.com/Cell-Objects/mitosis-go/go/internal/engine/wire"
	"github.com/Cell-Objects/mitosis-go/go/internal/enginecalls/body"
	"github.com/Cell-Objects/mitosis-go/go/internal/enginecalls/hold"
	"github.com/Cell-Objects/mitosis-go/go/internal/ingress/cellcall"
	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
	"github.com/Cell-Objects/mitosis-go/go/internal/peertunnel"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/httpstatus"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/parts"
	wstunnel "github.com/Cell-Objects/mitosis-go/go/internal/websockets/tunnel"
)

type Cells interface {
	Fetch(ctx context.Context, call *cellcall.Call) (*cellcall.Response, error)
	RPC(ctx context.Context, call *peertunnel.RPC) (peertunnel.Body, error)
}

type Options struct {
	Cells   Cells                                                        `required:"calls the cell, here or on another node"`
	Gate    hold.Gate                                                    `required:"holds the call until the caller's saves are safe"`
	Scope   func(caller *cellhost.Request, scope string) (string, error) `optional:"the cell keeps the name the engine gave it: one customer per node"`
	Parking *wstunnel.Parking                                            `required:"keeps a socket of another node until the Worker answers with it"`
	Log     *slog.Logger
}

func Register(host *cellhost.Host, options Options) (busy func() int) {
	parts.Must(options)
	if options.Log == nil {
		options.Log = slog.Default()
	}
	h := &handler{Options: options}
	host.HandleRequests(cellhost.KindDoCall, h)
	return func() int { return int(h.busy.Load()) }
}

type handler struct {
	Options
	busy atomic.Int64
}

func refused(kind wire.ErrorKind, text string) *wire.Error {
	return &wire.Error{Kind: kind, Message: text}
}

func reply(r *cellhost.Request, m *wire.DoCallReply, uploads ...*conn.Upload) error {
	return r.Reply(&wire.ToEngine{Msg: &wire.ToEngine_DoCallReply{DoCallReply: m}}, uploads...)
}

func causeOf(ctx context.Context, r *cellhost.Request) error {
	var aborted *conn.AbortedError
	if errors.As(context.Cause(ctx), &aborted) && aborted.Reason != wire.AbortReason_ABORT_REASON_DISCONNECTED && !r.CallerLeft() {
		if aborted.Reason == wire.AbortReason_ABORT_REASON_SHUTTING_DOWN {
			return cellcall.ErrShutdown
		}
		return cellcall.ErrAborted
	}
	return cellcall.ErrDisconnected
}

func readerGone(r *cellhost.Request, gone error) error {
	if body.Cancelled(gone, wire.StreamCode_STREAM_CODE_CANCELLED) && !r.CallerLeft() {
		return cellcall.ErrAborted
	}
	return cellcall.ErrDisconnected
}

func (h *handler) Serve(ctx context.Context, r *cellhost.Request) {
	h.busy.Add(1)
	answered := sync.OnceFunc(func() { h.busy.Add(-1) })
	defer answered()
	call := r.Message.GetDoCall()
	sent, err := take(r, call)
	if err != nil {
		_ = reply(r, &wire.DoCallReply{Error: refused(wire.ErrorKind_ERROR_KIND_INVALID_ARGUMENT, err.Error())})
		return
	}
	fault := h.admit(ctx, r, call)
	if fault != nil {
		sent.Refuse()
		traceDecision(r, "egress.do_call", "refused", fault, slog.String("target", call.GetScope()))
		h.Log.Warn("refused a cell call", "event", "do_call_refused", "cell", r.Cell(), "req_id", r.ReqID(),
			"target", call.GetScope(), logline.ErrorText(fault.GetKind().String()), "reason", fault.GetMessage())
		_ = reply(r, &wire.DoCallReply{Error: fault})
		return
	}
	scope := call.GetScope()
	if h.Scope != nil {
		if scope, err = h.Scope(r, scope); err != nil {
			sent.Refuse()
			_ = reply(r, &wire.DoCallReply{Error: refused(wire.ErrorKind_ERROR_KIND_EGRESS_DENIED, err.Error())})
			return
		}
	}
	calling, cancel := context.WithCancelCause(context.WithoutCancel(ctx))
	parked := false
	defer func() {
		if !parked {
			cancel(nil)
		}
	}()
	following := context.AfterFunc(ctx, func() { cancel(causeOf(ctx, r)) })
	follow := func() bool { answered(); return following() }
	defer follow()
	switch form := call.GetCall().(type) {
	case *wire.DoCall_Fetch:
		parked = h.fetch(calling, cancel, follow, r, call, scope, form.Fetch, sent)
	case *wire.DoCall_Rpc:
		h.rpc(calling, cancel, follow, r, call, scope, form.Rpc, sent.Stream)
	default:
		follow()
		_ = reply(r, &wire.DoCallReply{Error: refused(wire.ErrorKind_ERROR_KIND_INVALID_ARGUMENT, "the call is neither a fetch nor an RPC")})
	}
}

func (h *handler) rpc(calling context.Context, cancel context.CancelCauseFunc, follow func() bool, r *cellhost.Request, call *wire.DoCall, scope string, rpc *wire.DoRpc, args *conn.RecvStream) {
	target := &peertunnel.RPC{
		Scope: scope, Name: call.GetName(), Method: rpc.GetMethod(),
		Args: rpcBytes(rpc.GetArgs()), JSON: isJSON(rpc.GetArgs()),
		Origin: cellhost.Origin{Order: call.GetOrder()}, Visitor: r.VisitorHost(),
	}
	if args != nil {
		target.ArgsStream, target.ArgsLength = body.NewReader(calling, args, uploadCode), args.Length()
	}
	result, err := h.Cells.RPC(calling, target)
	if target.ArgsStream != nil {
		_ = target.ArgsStream.Close()
	}
	if err != nil {
		follow()
		_ = reply(r, &wire.DoCallReply{Error: rpcFailure(calling, r, call.GetScope(), err)})
		return
	}
	data := &wire.RpcData{Kind: &wire.RpcData_V8{V8: result.Bytes}}
	switch {
	case target.JSON && result.Stream != nil:
		_ = result.Stream.Close()
		follow()
		_ = reply(r, &wire.DoCallReply{Error: refused(wire.ErrorKind_ERROR_KIND_INTERNAL, "the RPC result came in another encoding")})
		return
	case target.JSON:
		data.Kind = &wire.RpcData_Json{Json: string(result.Bytes)}
	case result.Stream != nil || len(result.Bytes) > cellhost.RPCInline:
		source, length := result.Stream, result.Length
		if source == nil {
			source, length = io.NopCloser(bytes.NewReader(result.Bytes)), int64(len(result.Bytes))
		}
		kind := &wire.RpcData_V8Stream{}
		data.Kind = kind
		sending := body.Stream(source, length, func(handle uint64) { kind.V8Stream = handle })
		follow()
		if err := reply(r, &wire.DoCallReply{Result: &wire.DoCallReply_Data{Data: data}}, sending.Uploads...); err != nil {
			cancel(cellcall.ErrDisconnected)
			sending.Abandon()
			return
		}
		sending.Pump(calling, func(gone error) { cancel(readerGone(r, gone)) }, func(err error) wire.StreamCode { return resetCode(calling, err) })
		return
	}
	follow()
	_ = reply(r, &wire.DoCallReply{Result: &wire.DoCallReply_Data{Data: data}})
}

func (h *handler) admit(ctx context.Context, r *cellhost.Request, call *wire.DoCall) *wire.Error {
	switch {
	case call.GetScope() == "":
		return refused(wire.ErrorKind_ERROR_KIND_INVALID_ARGUMENT, "the call names no cell")
	case call.GetCall() == nil:
		return refused(wire.ErrorKind_ERROR_KIND_INVALID_ARGUMENT, "the call is neither a fetch nor an RPC")
	}
	if order := call.GetOrder(); order != nil && (order.GetCallerReqId() != r.ReqID() || order.GetCallerCell() != r.Cell()) {
		return refused(wire.ErrorKind_ERROR_KIND_INVALID_ARGUMENT, "the call's order belongs to another request")
	}
	if ticket := call.GetTicket(); ticket != nil {
		return hold.Check(ctx, h.Gate, r, ticket)
	}
	return nil
}

func take(r *cellhost.Request, call *wire.DoCall) (body.Claimed, error) {
	args, streamed := call.GetRpc().GetArgs().GetKind().(*wire.RpcData_V8Stream)
	if !streamed {
		sent, _, err := outcome.Get(body.Claim(r, call.GetFetch().GetBody()))
		return sent, err
	}
	stream, err := r.Node.Claim(args.V8Stream, r.Owner())
	if err != nil {
		return body.Claimed{}, fmt.Errorf("the RPC arguments: %w", err)
	}
	return body.Claimed{Stream: stream}, nil
}

func rpcBytes(data *wire.RpcData) []byte {
	if _, ok := data.GetKind().(*wire.RpcData_Json); ok {
		return []byte(data.GetJson())
	}
	return data.GetV8()
}

func isJSON(data *wire.RpcData) bool {
	_, ok := data.GetKind().(*wire.RpcData_Json)
	return ok
}

func (h *handler) fetch(calling context.Context, cancel context.CancelCauseFunc, follow func() bool, r *cellhost.Request, call *wire.DoCall, scope string, fetch *wire.DoFetch, sent body.Claimed) (parked bool) {
	target := &cellcall.Call{
		Scope: scope, Name: call.GetName(), Method: fetch.GetHead().GetMethod(), URL: fetch.GetHead().GetUrl(),
		Header:  http.Header{},
		Origin:  cellhost.Origin{Order: call.GetOrder(), Parent: call.GetParent(), DeliverAbort: call.GetDeliverAbortToHandler()},
		Visitor: r.VisitorHost(),
	}
	target.Header = body.Headers(fetch.GetHead().GetHeaders())
	target.Body = peertunnel.Body{Bytes: sent.Inline}
	if sent.Stream != nil {
		target.Body = peertunnel.Body{Stream: body.NewReader(calling, sent.Stream, uploadCode), Length: sent.Stream.Length()}
	}

	response, err := h.Cells.Fetch(calling, target)
	if err != nil {
		if target.Body.Stream != nil {
			_ = target.Body.Stream.Close()
		}
		follow()
		_ = reply(r, &wire.DoCallReply{Error: fetchFailure(calling, r, scope, err)})
		return
	}
	answer := &wire.HttpResponse{Head: &wire.HttpResponseHead{Status: uint32(response.Status), Headers: body.WireHeaders(response.Header)}}
	if response.Upgraded != nil {
		follow()
		return h.park(r, response, scope, answer, func() { cancel(nil) })
	}
	if socket := response.WebSocket; socket != nil {
		answer.Websocket = &wire.WsUpgrade{Kind: &wire.WsUpgrade_Cell{Cell: &wire.WsTarget{Id: socket.ID, Scope: socket.Cell, Hibernatable: socket.Hibernatable}}}
		r.GiveSocket(socket.ID, socket.Cell)
		if socket.Cell == "" {
			answer.Websocket.Kind = &wire.WsUpgrade_WorkerWsId{WorkerWsId: socket.ID}
		}
	}
	length := response.Body.Length
	if length == 0 {
		length = -1
	}
	sending := body.Prepare(body.Out{Bytes: response.Body.Bytes, Stream: response.Body.Stream, Length: length})
	answer.Body = sending.Body
	follow()
	if err := reply(r, &wire.DoCallReply{Result: &wire.DoCallReply_Response{Response: answer}}, sending.Uploads...); err != nil {
		cancel(cellcall.ErrDisconnected)
		sending.Abandon()
		return
	}
	sending.Pump(calling, func(gone error) { cancel(readerGone(r, gone)) }, func(err error) wire.StreamCode { return resetCode(calling, err) })
	return false
}

func (h *handler) park(r *cellhost.Request, response *cellcall.Response, scope string, answer *wire.HttpResponse, cancel func()) bool {
	if response.Body.Stream != nil {
		_ = response.Body.Stream.Close()
	}
	tunnel := h.Parking.Park(r.ReqID(), response.Upgraded, cancel)
	if tunnel == 0 {
		_ = reply(r, &wire.DoCallReply{Error: refused(wire.ErrorKind_ERROR_KIND_UNSUPPORTED, errAnswered)})
		return true
	}
	answer.Websocket = &wire.WsUpgrade{Kind: &wire.WsUpgrade_Cell{Cell: &wire.WsTarget{Scope: scope, Tunnel: &tunnel}}}
	_ = reply(r, &wire.DoCallReply{Result: &wire.DoCallReply_Response{Response: answer}})
	return true
}

const errAnswered = "the request has ended: a WebSocket of a cell on another node is taken only while it runs"

func resetCode(calling context.Context, err error) wire.StreamCode {
	var stop actor.StopError
	switch {
	case errors.As(err, &stop) && stop.Reason == actor.CancelStopping, errors.Is(err, cellcall.ErrShutdown),
		errors.Is(context.Cause(calling), cellcall.ErrShutdown):
		return wire.StreamCode_STREAM_CODE_SHUTTING_DOWN
	case errors.Is(context.Cause(calling), cellcall.ErrAborted):
		return wire.StreamCode_STREAM_CODE_CANCELLED
	case calling.Err() != nil:
		return wire.StreamCode_STREAM_CODE_DISCONNECTED
	}
	return wire.StreamCode_STREAM_CODE_UPSTREAM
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

func failure(calling context.Context, r *cellhost.Request, err error) *wire.Error {
	fault := classify(calling, err)
	traceDecision(r, "egress.do_call.failure", "failed", fault, slog.String("err", err.Error()))
	return fault
}

func classify(calling context.Context, err error) *wire.Error {
	if cause := context.Cause(calling); cause != nil {
		switch {
		case errors.Is(cause, cellcall.ErrAborted):
			return refused(wire.ErrorKind_ERROR_KIND_CANCELLED, "the call was aborted")
		case errors.Is(cause, cellcall.ErrShutdown):
			return refused(wire.ErrorKind_ERROR_KIND_SHUTTING_DOWN, "the node is shutting down")
		}
		return refused(wire.ErrorKind_ERROR_KIND_DISCONNECTED, "the caller is gone")
	}
	var (
		withheld  *cellcall.GateError
		gate      actor.GateError
		unrouted  *cellcall.RouteError
		route     actor.RouteError
		handler   *cellcall.HandlerError
		unsampled *cellhost.UnsampledError
		away      *cellcall.UnreachableError
	)
	switch {
	case errors.As(err, &withheld):
		return refused(verdictKind(withheld.Verdict), "route failed: "+withheld.Verdict)
	case errors.As(err, &gate):
		verdict := gate.Verdict.Error()
		if errors.As(gate.Verdict, &route) {
			verdict = route.Kind.String()
		}
		return refused(verdictKind(verdict), "route failed: "+verdict)
	case errors.Is(err, cellcall.ErrOverloaded):
		return refused(wire.ErrorKind_ERROR_KIND_CELL_OVERLOADED, err.Error())
	case errors.As(err, &unrouted):
		return refused(routeKind(unrouted.Reason), err.Error())
	case errors.As(err, &route):
		return refused(routeKind(route.Kind.String()), err.Error())
	case errors.As(err, &handler):
		return refused(wire.ErrorKind_ERROR_KIND_HANDLER_FAILED, handler.Message)
	case errors.As(err, &unsampled):
		return refused(unsampled.Kind, "the cell's answer was withheld")
	case errors.Is(err, cellhost.ErrEngineLost):
		return refused(wire.ErrorKind_ERROR_KIND_RUNTIME_FAILED, err.Error())
	case errors.As(err, &away):
		return unreachable(away.Scope, "")
	case errors.Is(err, cellcall.ErrShutdown):
		return refused(wire.ErrorKind_ERROR_KIND_SHUTTING_DOWN, err.Error())
	}
	if kind, ok := cellhost.KindOf(err); ok {
		var peer *conn.PeerError
		errors.As(err, &peer)
		return refused(kind, peer.Words())
	}
	return refused(wire.ErrorKind_ERROR_KIND_INTERNAL, err.Error())
}

const routingMarker = "__CELLOBJECTS_DO_ROUTING_ERROR__:"

func fetchFailure(calling context.Context, r *cellhost.Request, scope string, err error) *wire.Error {
	if context.Cause(calling) != nil || !errors.Is(err, cellcall.ErrNotRun) {
		return failure(calling, r, err)
	}
	fault := unreachable(scope, "")
	traceDecision(r, "egress.do_call.failure", "failed", fault, slog.String("err", err.Error()))
	return fault
}

func unreachable(scope, words string) *wire.Error {
	detail, _ := json.Marshal(struct {
		Scope   string `json:"scope"`
		Message string `json:"message,omitempty"`
	}{scope, words})
	return refused(wire.ErrorKind_ERROR_KIND_NODE_UNAVAILABLE, routingMarker+string(detail))
}

func remoteRPCFailure(err error) string {
	var (
		status *cellcall.StatusError
		read   *cellcall.BodyError
		away   *cellcall.UnreachableError
	)
	switch {
	case errors.Is(err, cellcall.ErrStaleOwner):
		return "remote RPC owner remained stale until the retry deadline"
	case errors.As(err, &status):
		return "remote RPC failed with " + statusLine(status.Status)
	case errors.As(err, &read):
		return "remote RPC body: " + whyAway(read)
	case errors.As(err, &away) && away.Stale():
		return "remote RPC owner was stale"
	case errors.As(err, &away):
		return "remote RPC transport failed: " + whyAway(away)
	}
	return ""
}

func whyAway(err error) string {
	var (
		system  syscall.Errno
		timeout interface{ Timeout() bool }
	)
	switch {
	case errors.As(err, &timeout) && timeout.Timeout():
		return "it did not answer in time"
	case errors.As(err, &system):
		return system.Error()
	case errors.Is(err, io.ErrUnexpectedEOF):
		return io.ErrUnexpectedEOF.Error()
	}
	return "the connection to its node failed"
}

func statusLine(code int) string { return httpstatus.Display(code) }

func rpcFailure(calling context.Context, r *cellhost.Request, scope string, err error) *wire.Error {
	fault := failure(calling, r, err)
	var (
		withheld *cellcall.GateError
		gate     actor.GateError
		unrouted *cellcall.RouteError
		route    actor.RouteError
	)
	if context.Cause(calling) == nil {
		text := remoteRPCFailure(err)
		var away *cellcall.UnreachableError
		switch {
		case errors.Is(err, cellcall.ErrNotRun):
			return unreachable(scope, cellcall.ErrNotRun.Error())
		case errors.Is(err, cellcall.ErrStaleOwner), errors.As(err, &away) && away.Stale():
			return unreachable(scope, text)
		case text != "":
			fault.Message = text
			return fault
		}
	}
	switch {
	case context.Cause(calling) != nil, errors.As(err, &withheld), errors.As(err, &gate), errors.Is(err, cellcall.ErrOverloaded):
	case errors.As(err, &unrouted):
		fault.Message = "route RPC " + scope + ": " + unrouted.Reason
	case errors.As(err, &route):
		fault.Message = "route RPC " + scope + ": " + route.Kind.String()
	}
	return fault
}

func verdictKind(verdict string) wire.ErrorKind {
	switch verdict {
	case core.RequestErrorDurabilityUnproven.String():
		return wire.ErrorKind_ERROR_KIND_DURABILITY_UNPROVEN
	case core.RequestErrorNodeFenced.String():
		return wire.ErrorKind_ERROR_KIND_NODE_FENCED
	}
	return wire.ErrorKind_ERROR_KIND_GATE_REFUSED
}

func routeKind(reason string) wire.ErrorKind {
	switch reason {
	case core.RequestErrorNodeUnavailable.String():
		return wire.ErrorKind_ERROR_KIND_NODE_UNAVAILABLE
	case core.RequestErrorResolveFailed.String():
		return wire.ErrorKind_ERROR_KIND_RESOLVE_FAILED
	case core.RequestErrorAcquireFailed.String():
		return wire.ErrorKind_ERROR_KIND_ACQUIRE_FAILED
	case core.RequestErrorRestoreFailed.String():
		return wire.ErrorKind_ERROR_KIND_RESTORE_FAILED
	case core.RequestErrorRuntimeFailed.String():
		return wire.ErrorKind_ERROR_KIND_RUNTIME_FAILED
	case core.RequestErrorPublishFailed.String():
		return wire.ErrorKind_ERROR_KIND_PUBLISH_FAILED
	case core.RequestErrorNodeFenced.String():
		return wire.ErrorKind_ERROR_KIND_NODE_FENCED
	case core.RequestErrorPeerIncompatible.String():
		return wire.ErrorKind_ERROR_KIND_PEER_INCOMPATIBLE
	case core.RequestErrorCapacityExhausted.String():
		return wire.ErrorKind_ERROR_KIND_CAPACITY_EXHAUSTED
	case core.RequestErrorDurabilityUnproven.String():
		return wire.ErrorKind_ERROR_KIND_DURABILITY_UNPROVEN
	}
	return wire.ErrorKind_ERROR_KIND_INTERNAL
}
