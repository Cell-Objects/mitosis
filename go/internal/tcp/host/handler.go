package host

import (
	"context"
	"errors"
	"math"
	"strconv"

	"github.com/Cell-Objects/mitosis-go/go/internal/actor"
	"github.com/Cell-Objects/mitosis-go/go/internal/cellhost"
	"github.com/Cell-Objects/mitosis-go/go/internal/egress/dial"
	"github.com/Cell-Objects/mitosis-go/go/internal/engine/conn"
	"github.com/Cell-Objects/mitosis-go/go/internal/engine/wire"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/scope"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/parts"
	"github.com/Cell-Objects/mitosis-go/go/internal/tcp/client"
)

type Options struct {
	Client *client.Client                        `required:"dials through the egress policy"`
	Table  *Table                                `required:"knows whose connection each is, and how many there are"`
	Tenant func(caller *cellhost.Request) string `required:"keeps one customer's limits from another's"`
}

func Register(host *cellhost.Host, options Options) {
	parts.Must(options)
	host.HandleRequests(cellhost.KindTcp, &handler{options})
}

type handler struct{ Options }

func reply(r *cellhost.Request, m *wire.TcpReply, uploads ...*conn.Upload) error {
	return r.Reply(&wire.ToEngine{Msg: &wire.ToEngine_TcpReply{TcpReply: m}}, uploads...)
}

func refuse(r *cellhost.Request, kind wire.ErrorKind, text string) {
	_ = reply(r, &wire.TcpReply{Error: &wire.Error{Kind: kind, Message: text}})
}

func (h *handler) Serve(ctx context.Context, r *cellhost.Request) {
	call := r.Message.GetTcp()
	connect, upgrade := call.GetConnect(), call.GetStartTls()
	if port := connect.GetPort(); port > math.MaxUint16 {
		refuse(r, wire.ErrorKind_ERROR_KIND_INVALID_ARGUMENT, "Specified address has a port outside 0 to 65535: "+strconv.FormatUint(uint64(port), 10))
		return
	}
	stream := connect.GetWriteStream()
	if upgrade != nil {
		stream = upgrade.GetWriteStream()
	}
	write, err := r.Node.Claim(stream, r.Owner())
	if err != nil {
		refuse(r, wire.ErrorKind_ERROR_KIND_INVALID_ARGUMENT, "the write stream: "+err.Error())
		return
	}
	write.TellWaits()
	var p *pump
	if upgrade != nil {
		p, err = h.startTLS(ctx, r, upgrade, write)
	} else {
		p, err = h.connect(ctx, r, connect, write)
	}
	if err != nil {
		write.Cancel(wire.StreamCode_STREAM_CODE_REFUSED)
		refuse(r, faultOf(err), err.Error())
		return
	}
	h.start(r, p)
}

func (h *handler) start(r *cellhost.Request, p *pump) {
	answer := &wire.TcpReply{Socket: p.entry.id}
	read := &conn.Upload{Length: -1}
	read.Name = func(handle uint64) {
		answer.ReadStream = handle
		if p.read = read.Stream(); p.read != nil {
			p.entry.carriedBy(p)
		}
	}
	err := reply(r, answer, read)
	if err != nil && p.read == nil {
		p.write.Cancel(wire.StreamCode_STREAM_CODE_REFUSED)
		p.peer.Abort()
		p.entry.gone()
		return
	}
	go p.run()
	if err != nil {
		p.abort(err)
	}
}

func (h *handler) connect(ctx context.Context, r *cellhost.Request, call *wire.TcpConnect, write *conn.RecvStream) (*pump, error) {
	e, err := h.Table.take(ownerOf(r))
	if err != nil {
		return nil, err
	}
	return h.carry(ctx, e, write, func(ctx context.Context) (*client.Conn, error) {
		if err := e.count(ctx); err != nil {
			return nil, err
		}
		return h.Client.Dial(ctx, client.Request{
			Tenant: h.Tenant(r), Host: call.GetHostname(), Port: uint16(call.GetPort()), Secure: call.GetSecure(),
		})
	})
}

func (h *handler) startTLS(ctx context.Context, r *cellhost.Request, call *wire.TcpStartTls, write *conn.RecvStream) (*pump, error) {
	before, err := h.Table.upgrade(ownerOf(r), call.GetSocket())
	if err != nil {
		if before != nil {
			before.write.CancelWith(wire.StreamCode_STREAM_CODE_UPSTREAM, before.why(err))
		}
		return nil, err
	}
	return h.carry(ctx, before.entry, write, func(ctx context.Context) (*client.Conn, error) {
		return before.upgrade(ctx, call.GetServerName())
	})
}

func (h *handler) carry(
	ctx context.Context, e *entry, write *conn.RecvStream,
	how func(context.Context) (*client.Conn, error),
) (*pump, error) {
	peer, err := e.open(ctx, how)
	if err != nil {
		e.gone()
		return nil, err
	}
	return newPump(e, peer, write, h.Client), nil
}

func ownerOf(r *cellhost.Request) owner {
	o := owner{node: r.Node, app: r.App}
	class := scope.RuntimeClassOfCell(r.Cell())
	if r.Cell() == "" || class.Runs() {
		o.req, o.run = r.ReqID(), class == scope.Workflow
	} else {
		o.cell, o.epoch, o.gone = r.Cell(), r.Epoch(), r.CellGone()
	}
	return o
}

func faultOf(err error) wire.ErrorKind {
	var (
		noPlace   full
		ended     cut
		budget    actor.ErrOutboundRefused
		withdrawn *conn.AbortedError
		denied    *dial.Denied
	)
	switch {
	case errors.As(err, &noPlace):
		return wire.ErrorKind_ERROR_KIND_CAPACITY_EXHAUSTED
	case errors.As(err, &budget):
		return wire.ErrorKind_ERROR_KIND_BUDGET_EXCEEDED
	case errors.As(err, &ended):
		return wire.ErrorKind_ERROR_KIND_STALE_EPOCH
	case errors.Is(err, client.ErrClosed):
		return wire.ErrorKind_ERROR_KIND_NOT_FOUND
	case errors.Is(err, client.ErrSecure):
		return wire.ErrorKind_ERROR_KIND_INVALID_ARGUMENT
	case errors.Is(err, errRequestOver), errors.Is(err, errNodeStops), errors.Is(err, actor.ErrStopped), errors.As(err, &withdrawn):
		return wire.ErrorKind_ERROR_KIND_CANCELLED
	case errors.As(err, &denied):
		return wire.ErrorKind_ERROR_KIND_EGRESS_DENIED
	}
	return wire.ErrorKind_ERROR_KIND_UPSTREAM
}
