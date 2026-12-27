package node

import (
	"context"
	"errors"
	"log/slog"
	"math"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/actor"
	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
	policyline "github.com/Cell-Objects/mitosis-go/go/internal/policy/line"
	tcphost "github.com/Cell-Objects/mitosis-go/go/internal/tcp/host"
	wshost "github.com/Cell-Objects/mitosis-go/go/internal/websockets/host"
	wshub "github.com/Cell-Objects/mitosis-go/go/internal/websockets/hub"
	wstunnel "github.com/Cell-Objects/mitosis-go/go/internal/websockets/tunnel"
)

func newSockets(to *connections, c *cells, log *slog.Logger, lines policyline.VisitorSocket) (*wshost.Host, *wstunnel.Splices) {
	options := connect(to, wshost.Options{Host: c.host, Cells: socketCells{c}, Log: log, Unfinished: c.unfinished, Unread: c.unread})
	options.Unclaimed, options.FlushWait, options.CloseWait = socketTimers(lines)
	return wshost.New(options), &wstunnel.Splices{Linger: lines.Close}
}

func socketTimers(lines policyline.VisitorSocket) (unclaimed, flush, closing time.Duration) {
	return lines.Unclaimed, lines.Flush, lines.Close
}

type socketCells struct{ c *cells }

func (s socketCells) cells() wshost.Cells { return wshost.Actor(s.c.handle) }

func (s socketCells) Route(ctx context.Context, cell string, ws, client uint64) (uint64, func(), error) {
	return s.cells().Route(ctx, cell, ws, client)
}

func (s socketCells) Output(request uint64, cell string, frames actor.Frames, write, observed option.Opt[uint64]) error {
	return s.cells().Output(request, cell, frames, write, observed)
}

func (s socketCells) Gate(ctx context.Context, cell string, ticket actor.GateTicket) error {
	return s.cells().Gate(ctx, cell, ticket)
}

func (s socketCells) Opened(ctx context.Context, cell string, ws uint64, hibernatable bool) error {
	return s.cells().Opened(ctx, cell, ws, hibernatable)
}

func (s socketCells) Closed(cell string, ws uint64) { s.cells().Closed(cell, ws) }

type transports struct {
	websockets actor.Sockets
	tcp        *tcphost.Table
}

func (t transports) Close(id uint64, code uint16, reason string) {
	if tcphost.IsID(id) {
		t.tcp.CloseSocket(id, reason)
		return
	}
	t.websockets.Close(id, code, reason)
}

func (t transports) CloseScope(cell string, code uint16, reason string) {
	t.websockets.CloseScope(cell, code, reason)
	t.tcp.CloseScope(cell, reason)
}

func (t transports) Unregister(id uint64) {
	if tcphost.IsID(id) {
		t.tcp.Unregister(id)
		return
	}
	t.websockets.Unregister(id)
}

var errNumberOfTCP = errors.New("a WebSocket cannot have the number of a TCP connection")

type tcpCore struct{ c *cells }

func (t tcpCore) WebSocketOpened(ctx context.Context, cell string, id uint64, kind core.WebSocketKind) error {
	return t.c.handle.WebSocketOpened(ctx, cell, id, kind)
}

func (t tcpCore) WebSocketClosed(cell string, id uint64) { t.c.handle.WebSocketClosed(cell, id) }

func newTCP(to *connections, c *cells) *tcphost.Table {
	return tcphost.NewTable(connect(to, tcphost.TableOptions{
		Cells: c.host, Core: tcpCore{c}, Workers: int(min(c.outboundPins, math.MaxInt32)), PerObject: c.settings.tcpPerObject(),
	}))
}

type refusedSocket struct {
	err    error
	socket actor.AcceptedSocket
}

func (e *refusedSocket) Error() string { return e.err.Error() }
func (e *refusedSocket) Unwrap() error { return e.err }

func accepted(socket actor.AcceptedSocket) *wshub.Socket {
	return &wshub.Socket{ID: socket.ID, Cell: socket.Cell, Hibernatable: socket.Hibernatable}
}
