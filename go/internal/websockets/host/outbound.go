package host

import (
	"context"
	"errors"
	"fmt"
	"net"

	"github.com/Cell-Objects/mitosis-go/go/internal/engine/conn"
	"github.com/Cell-Objects/mitosis-go/go/internal/engine/wire"
	wshub "github.com/Cell-Objects/mitosis-go/go/internal/websockets/hub"
)

var errNoOutbound = errors.New("no outbound WebSocket of this cell is carried here")

type ClosedError struct {
	Code   uint16
	Reason string
}

func (e *ClosedError) Error() string {
	return fmt.Sprintf("the WebSocket was closed with %d before it opened: %s", e.Code, e.Reason)
}

func (h *Host) Reserve(cell string, id uint64, node *conn.Node) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return ErrClosed
	}
	if h.sockets[id] != nil {
		return fmt.Errorf("WebSocket %d is carried already", id)
	}
	h.sockets[id] = &socket{id: id, cell: cell, node: node, reserved: true, room: make(chan struct{})}
	return nil
}

func (h *Host) Unreserve(id uint64) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if sock := h.sockets[id]; sock != nil && sock.reserved && !sock.attached {
		delete(h.sockets, id)
	}
}

func closeReservedLocked(sock *socket, code uint16, reason string) bool {
	if sock == nil || !sock.reserved || sock.attached {
		return false
	}
	if sock.closedEarly == nil {
		sock.closedEarly = &ClosedError{Code: code, Reason: reason}
	}
	return true
}

func (h *Host) ServeOutbound(cell string, id uint64, node *conn.Node, stream net.Conn) error {
	served, err := wshub.UpgradeStream(stream)
	if err != nil {
		return err
	}
	s := wshub.Socket{ID: id, Cell: cell}
	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		return ErrClosed
	}
	sock := h.socketLocked(s)
	switch {
	case sock.closedEarly != nil:
		delete(h.sockets, id)
		h.mu.Unlock()
		return sock.closedEarly
	case sock.lost:
		delete(h.sockets, id)
		h.mu.Unlock()
		return &ClosedError{Code: 1011, Reason: "the engine behind this WebSocket restarted"}
	case sock.cell != cell:
		h.mu.Unlock()
		return fmt.Errorf("WebSocket %d is not one of %s", id, cell)
	}
	sock.node, sock.attached = node, true
	h.mu.Unlock()
	h.work.Go(func() { h.hub.Serve(h.ctx, s, served) })
	return nil
}

func (h *Host) Open(ctx context.Context, cell string, id uint64, protocol string) error {
	h.mu.Lock()
	sock := h.sockets[id]
	h.mu.Unlock()
	if sock == nil || sock.cell != cell {
		return errNoOutbound
	}
	ev, err := h.deliver(ctx, sock, &wire.ToEngine{Msg: &wire.ToEngine_WsOpen{WsOpen: &wire.WsOpen{
		WsId: id, Protocol: protocol,
	}}}, 0, nil)
	if err != nil {
		return err
	}
	select {
	case <-ev.settled:
		return nil
	case <-ctx.Done():
		return context.Cause(ctx)
	case <-h.ctx.Done():
		return ErrClosed
	}
}
