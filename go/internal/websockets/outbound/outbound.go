package outbound

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/cellhost"
	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/egress/dial"
	"github.com/Cell-Objects/mitosis-go/go/internal/egress/gate"
	"github.com/Cell-Objects/mitosis-go/go/internal/engine/conn"
	"github.com/Cell-Objects/mitosis-go/go/internal/engine/wire"
	"github.com/Cell-Objects/mitosis-go/go/internal/enginecalls/body"
	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/parts"
	wsclient "github.com/Cell-Objects/mitosis-go/go/internal/websockets/client"
	wshost "github.com/Cell-Objects/mitosis-go/go/internal/websockets/host"
	wshub "github.com/Cell-Objects/mitosis-go/go/internal/websockets/hub"
	wstunnel "github.com/Cell-Objects/mitosis-go/go/internal/websockets/tunnel"
)

type Core interface {
	WebSocketOpened(ctx context.Context, cell string, websocket uint64, kind core.WebSocketKind) error
	WebSocketClosed(cell string, websocket uint64)
}

type Sockets interface {
	Reserve(cell string, id uint64, node *conn.Node) error
	Unreserve(id uint64)
	ServeOutbound(cell string, id uint64, node *conn.Node, stream net.Conn) error
	Open(ctx context.Context, cell string, id uint64, protocol string) error
	Take(id uint64, cell string) (hibernatable, ok bool)
	Serve(ctx context.Context, s wshub.Socket, c net.Conn)
	Reject(ctx context.Context, s wshub.Socket, reason string)
	Bound(node *conn.Node, req, id, generation uint64, stream net.Conn) error
}

type Cells interface {
	Opened(cell string, epoch uint64) (*conn.Node, error)
}

type Options struct {
	Client        *wsclient.Client                      `required:"dials through the egress policy"`
	Sockets       Sockets                               `required:"carries the socket through the Hub"`
	Core          Core                                  `required:"counts each cell's outbound sockets"`
	Cells         Cells                                 `required:"says whether the dialing activation still runs"`
	Tenant        func(caller *cellhost.Request) string `required:"keeps one customer's limits from another's"`
	Inbound       int
	WorkerSockets int
	Parking       *wstunnel.Parking `optional:"accept() of a socket of another node is refused"`
	Log           *slog.Logger
}

func Register(host *cellhost.Host, options Options) *Handler {
	parts.Must(options)
	if options.Log == nil {
		options.Log = slog.Default()
	}
	if options.Inbound <= 0 {
		options.Inbound = wshost.DefaultInbound
	}
	ctx, stop := context.WithCancel(context.Background())
	h := &Handler{Options: options, ctx: ctx, stop: stop}
	host.HandleRequests(cellhost.KindWsConnect, h)
	return h
}

const PerRequest = 6

type Handler struct {
	Options
	ctx       context.Context
	stop      context.CancelFunc
	heldMu    sync.Mutex
	held      map[uint64]int
	heldTotal int
	mu        sync.Mutex
	closed    bool
	work      sync.WaitGroup
}

func (h *Handler) Close() {
	h.mu.Lock()
	h.closed = true
	h.mu.Unlock()
	h.stop()
	h.work.Wait()
}

func (h *Handler) spawn(f func()) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return false
	}
	h.work.Go(f)
	return true
}

func reply(r *cellhost.Request, m *wire.WsConnectReply, uploads ...*conn.Upload) error {
	return r.Reply(&wire.ToEngine{Msg: &wire.ToEngine_WsConnectReply{WsConnectReply: m}}, uploads...)
}

func refuse(r *cellhost.Request, kind wire.ErrorKind, text string) {
	_ = reply(r, &wire.WsConnectReply{Error: &wire.Error{Kind: kind, Message: text}})
}

func (h *Handler) Serve(ctx context.Context, r *cellhost.Request) {
	call := r.Message.GetWsConnect()
	cell, id := r.Cell(), call.GetWsId()
	switch {
	case call.GetTarget() != nil && id != 0:
		h.bind(ctx, r, call)
		return
	case call.GetTarget() != nil:
		refuse(r, wire.ErrorKind_ERROR_KIND_INVALID_ARGUMENT, "a WebSocket's bind names no socket")
		return
	case id == 0:
		refuse(r, wire.ErrorKind_ERROR_KIND_INVALID_ARGUMENT, "a WebSocket's dial names no socket")
		return
	case cell == "":
		h.dialWorker(ctx, r, call)
		return
	}
	if err := h.Core.WebSocketOpened(ctx, cell, id, core.WebSocketKindOutbound); err != nil {
		refuse(r, wire.ErrorKind_ERROR_KIND_BUDGET_EXCEEDED, err.Error())
		return
	}
	if err := h.Sockets.Reserve(cell, id, r.Node); err != nil {
		h.Core.WebSocketClosed(cell, id)
		refuse(r, wire.ErrorKind_ERROR_KIND_INTERNAL, err.Error())
		return
	}
	given := false
	defer func() {
		if !given {
			h.Sockets.Unreserve(id)
			h.Core.WebSocketClosed(cell, id)
		}
	}()
	header := http.Header{}
	for _, field := range call.GetHeaders() {
		header.Add(field.GetName(), string(field.GetValue()))
	}
	remote, err := h.Client.Dial(ctx, wsclient.Request{
		Tenant: h.Tenant(r), Pass: gate.Ungated, URL: call.GetUrl(), Header: header, Protocols: call.GetProtocols(),
	})
	var declined *wsclient.Declined
	switch {
	case errors.As(err, &declined) && call.GetWantResponse():
		given = true
		h.Sockets.Unreserve(id)
		h.Core.WebSocketClosed(cell, id)
		h.answerDeclined(r, declined)
		return
	case errors.As(err, &declined):
		_ = declined.Body.Close()
		refuse(r, wire.ErrorKind_ERROR_KIND_UPSTREAM, declined.Error())
		return
	case err != nil:
		_ = reply(r, &wire.WsConnectReply{Error: failure(err)})
		return
	}
	if node, err := h.Cells.Opened(cell, r.Epoch()); ctx.Err() != nil || err != nil || node != r.Node {
		h.abandon(remote, 1012, "the Durable Object that opened this WebSocket was reset")
		refuse(r, wire.ErrorKind_ERROR_KIND_STALE_EPOCH, "the Durable Object was reset while its WebSocket was dialed")
		return
	}
	near, far := net.Pipe()
	end, err := h.Client.Over(ctx, far)
	if err == nil {
		err = h.Sockets.ServeOutbound(cell, id, r.Node, near)
	}
	if err != nil {
		_ = near.Close()
		code, reason, kind := uint16(1011), "the node could not carry the WebSocket", wire.ErrorKind_ERROR_KIND_INTERNAL
		var closed *wshost.ClosedError
		if errors.As(err, &closed) {
			code, reason, kind = closed.Code, closed.Reason, wire.ErrorKind_ERROR_KIND_STALE_EPOCH
		}
		h.abandon(remote, code, reason)
		refuse(r, kind, err.Error())
		return
	}
	answer := &wire.WsConnectReply{Protocol: remote.Protocol}
	if call.GetWantResponse() {
		answer.Response = &wire.HttpResponseHead{Status: http.StatusSwitchingProtocols, Headers: headers(remote.Header)}
	}
	if !h.spawn(func() { h.relay(cell, id, remote, end, true) }) {
		_ = near.Close()
		h.abandon(remote, 1001, "the node stops")
		given = true
		refuse(r, wire.ErrorKind_ERROR_KIND_CANCELLED, "the node stops")
		return
	}
	given = true
	_ = reply(r, answer)
}

func (h *Handler) dialWorker(ctx context.Context, r *cellhost.Request, call *wire.WsConnect) {
	id := call.GetWsId()
	release, refusal := h.holdWorkerSocket(r.ReqID())
	if refusal != "" {
		refuse(r, wire.ErrorKind_ERROR_KIND_CAPACITY_EXHAUSTED, refusal)
		return
	}
	carried := false
	defer func() {
		if !carried {
			release()
		}
	}()
	header := http.Header{}
	for _, field := range call.GetHeaders() {
		header.Add(field.GetName(), string(field.GetValue()))
	}
	remote, err := h.Client.Dial(ctx, wsclient.Request{
		Tenant: h.Tenant(r), Pass: gate.Ungated, URL: call.GetUrl(), Header: header, Protocols: call.GetProtocols(),
	})
	var declined *wsclient.Declined
	switch {
	case errors.As(err, &declined) && call.GetWantResponse():
		release()
		h.answerDeclined(r, declined)
		return
	case errors.As(err, &declined):
		_ = declined.Body.Close()
		refuse(r, wire.ErrorKind_ERROR_KIND_UPSTREAM, declined.Error())
		return
	case err != nil:
		_ = reply(r, &wire.WsConnectReply{Error: failure(err)})
		return
	case ctx.Err() != nil:
		h.abandon(remote, 1001, "request ended")
		refuse(r, wire.ErrorKind_ERROR_KIND_CANCELLED, "the WebSocket's dial was withdrawn")
		return
	}
	near, far := net.Pipe()
	end, err := h.Client.Over(ctx, far)
	if err == nil {
		err = h.Sockets.Bound(r.Node, r.ReqID(), id, r.Generation(), near)
	}
	if err != nil {
		_ = near.Close()
		if errors.Is(err, wshost.ErrWorkerEnded) {
			h.abandon(remote, 1001, "request ended")
			refuse(r, wire.ErrorKind_ERROR_KIND_CANCELLED, err.Error())
			return
		}
		h.abandon(remote, 1011, "the node could not carry the WebSocket")
		refuse(r, wire.ErrorKind_ERROR_KIND_INTERNAL, err.Error())
		return
	}
	answer := &wire.WsConnectReply{Protocol: remote.Protocol}
	if call.GetWantResponse() {
		answer.Response = &wire.HttpResponseHead{Status: http.StatusSwitchingProtocols, Headers: headers(remote.Header)}
	}
	carried = h.spawn(func() {
		defer release()
		h.relay("", id, remote, end, false)
	})
	if !carried {
		_ = near.Close()
		h.abandon(remote, 1001, "the node stops")
		refuse(r, wire.ErrorKind_ERROR_KIND_CANCELLED, "the node stops")
		return
	}
	_ = reply(r, answer)
}

func (h *Handler) holdWorkerSocket(req uint64) (release func(), refusal string) {
	h.heldMu.Lock()
	defer h.heldMu.Unlock()
	switch {
	case h.held[req] >= PerRequest:
		return nil, fmt.Sprintf("a Worker's request may hold at most %d outbound WebSockets at once", PerRequest)
	case h.WorkerSockets > 0 && h.heldTotal >= h.WorkerSockets:
		return nil, "this node holds as many outbound WebSockets of Workers as it may"
	}
	if h.held == nil {
		h.held = map[uint64]int{}
	}
	h.held[req]++
	h.heldTotal++
	var once sync.Once
	return func() {
		once.Do(func() {
			h.heldMu.Lock()
			defer h.heldMu.Unlock()
			if h.held[req]--; h.held[req] <= 0 {
				delete(h.held, req)
			}
			h.heldTotal--
		})
	}, ""
}

const errNotGiven = "accept(): the WebSocket was not given to this request, or a client took it"

func (h *Handler) bind(ctx context.Context, r *cellhost.Request, call *wire.WsConnect) {
	cell, id, target := r.Cell(), call.GetWsId(), call.GetTarget()
	remote, err := h.target(ctx, r, target)
	if err != nil {
		refuse(r, wire.ErrorKind_ERROR_KIND_NOT_FOUND, err.Error())
		return
	}
	near, far := net.Pipe()
	end, err := h.Client.Over(ctx, far)
	if err != nil {
		_ = near.Close()
		h.abandon(remote, 1011, "the node could not carry the WebSocket")
		refuse(r, wire.ErrorKind_ERROR_KIND_INTERNAL, err.Error())
		return
	}
	given := false
	defer func() {
		if !given {
			_ = near.Close()
			h.abandon(remote, 1011, "the node could not carry the WebSocket")
		}
	}()
	if cell == "" {
		if err := h.Sockets.Bound(r.Node, r.ReqID(), id, r.Generation(), near); err != nil {
			refuse(r, wire.ErrorKind_ERROR_KIND_INTERNAL, err.Error())
			return
		}
	} else {
		if err := h.Core.WebSocketOpened(ctx, cell, id, core.WebSocketKindOutbound); err != nil {
			refuse(r, wire.ErrorKind_ERROR_KIND_BUDGET_EXCEEDED, err.Error())
			return
		}
		err := h.Sockets.Reserve(cell, id, r.Node)
		if err == nil {
			err = h.Sockets.ServeOutbound(cell, id, r.Node, near)
			if err != nil {
				h.Sockets.Unreserve(id)
			}
		}
		if err != nil {
			h.Core.WebSocketClosed(cell, id)
			refuse(r, wire.ErrorKind_ERROR_KIND_INTERNAL, err.Error())
			return
		}
	}
	if !h.spawn(func() { h.relay(cell, id, remote, end, false) }) {
		refuse(r, wire.ErrorKind_ERROR_KIND_CANCELLED, "the node stops")
		return
	}
	given = true
	_ = reply(r, &wire.WsConnectReply{})
}

func (h *Handler) target(ctx context.Context, r *cellhost.Request, target *wire.WsTarget) (*wsclient.Conn, error) {
	if tunnel := target.GetTunnel(); tunnel != 0 {
		if h.Parking == nil {
			return nil, errors.New(errNotGiven)
		}
		stream, cancel, ok := h.Parking.Claim(r.ReqID(), tunnel)
		if !ok {
			return nil, errors.New(errNotGiven)
		}
		return h.Client.Over(ctx, wstunnel.Ending(stream, cancel))
	}
	id, scope := target.GetId(), target.GetScope()
	if !r.Given(id, scope) {
		return nil, errors.New(errNotGiven)
	}
	hibernatable, ok := h.Sockets.Take(id, scope)
	if !ok {
		return nil, errors.New(errNotGiven)
	}
	socket := wshub.Socket{ID: id, Cell: scope, Hibernatable: hibernatable}
	near, far := net.Pipe()
	served, err := wshub.UpgradeStream(near)
	if err != nil {
		_, _ = near.Close(), far.Close()
		h.Sockets.Reject(context.WithoutCancel(ctx), socket, err.Error())
		return nil, err
	}
	if !h.spawn(func() { h.Sockets.Serve(h.ctx, socket, served) }) {
		_, _ = near.Close(), far.Close()
		h.Sockets.Reject(context.WithoutCancel(ctx), socket, "the node stops")
		return nil, errors.New("the node stops")
	}
	return h.Client.Over(ctx, far)
}

func (h *Handler) relay(cell string, id uint64, remote, end *wsclient.Conn, open bool) {
	ctx, cut := context.WithCancel(h.ctx)
	defer cut()
	ended := make(chan struct{})
	go func() {
		defer close(ended)
		end.Run(ctx, pass{to: remote, cut: cut, budget: h.Inbound})
	}()
	if open {
		if err := h.Sockets.Open(ctx, cell, id, remote.Protocol); err != nil {
			h.Log.Warn("an outbound WebSocket's open event failed", "cell", cell, "ws_id", id, logline.Error(err))
			closing := wsclient.Message{Kind: wsclient.Close, Code: 1011, Reason: "the Durable Object did not take its WebSocket"}
			_ = remote.Send(gate.Proven, closing)
			_ = end.Send(gate.Proven, closing)
		}
	}
	remote.Run(ctx, pass{to: end, cut: cut, budget: h.Inbound})
	<-ended
}

type pass struct {
	to     *wsclient.Conn
	cut    context.CancelFunc
	budget int
}

func (p pass) Message(ctx context.Context, m wsclient.Message) error {
	if err := p.to.Drained(ctx, p.budget); err != nil {
		return err
	}
	return p.to.Send(gate.Proven, m)
}

func (p pass) Closed(code uint16, reason string, clean bool) {
	switch {
	case !clean || code == 1006:
		p.cut()
	case code == 1005:
		_ = p.to.Send(gate.Proven, wsclient.Message{Kind: wsclient.Close})
	default:
		_ = p.to.Send(gate.Proven, wsclient.Message{Kind: wsclient.Close, Code: code, Reason: reason})
	}
}

func (h *Handler) abandon(remote *wsclient.Conn, code uint16, reason string) {
	_ = remote.Send(gate.Proven, wsclient.Message{Kind: wsclient.Close, Code: code, Reason: reason})
	if !h.spawn(func() { remote.Run(h.ctx, discard{}) }) {
		ctx, cut := context.WithTimeout(context.Background(), 2*time.Second)
		defer cut()
		remote.Run(ctx, discard{})
	}
}

type discard struct{}

func (discard) Message(context.Context, wsclient.Message) error { return nil }
func (discard) Closed(uint16, string, bool)                     {}

func (h *Handler) answerDeclined(r *cellhost.Request, declined *wsclient.Declined) {
	sending := body.Prepare(body.Out{Stream: declined.Body, Length: -1})
	if err := reply(r, &wire.WsConnectReply{
		Response: &wire.HttpResponseHead{Status: uint32(declined.Status), Headers: headers(declined.Header)},
		Body:     sending.Body,
	}, sending.Uploads...); err != nil {
		sending.Abandon()
		return
	}
	sending.Pump(h.ctx, nil, func(error) wire.StreamCode { return wire.StreamCode_STREAM_CODE_UPSTREAM })
}

func headers(from http.Header) []*wire.Header {
	var to []*wire.Header
	for name, values := range from {
		for _, value := range values {
			to = append(to, &wire.Header{Name: name, Value: []byte(value)})
		}
	}
	return to
}

func failure(err error) *wire.Error {
	var denied *dial.Denied
	switch {
	case errors.As(err, &denied):
		return &wire.Error{Kind: wire.ErrorKind_ERROR_KIND_EGRESS_DENIED, Message: err.Error()}
	case errors.Is(err, context.Canceled):
		return &wire.Error{Kind: wire.ErrorKind_ERROR_KIND_CANCELLED, Message: "the WebSocket's dial was withdrawn"}
	}
	return &wire.Error{Kind: wire.ErrorKind_ERROR_KIND_UPSTREAM, Message: err.Error()}
}
