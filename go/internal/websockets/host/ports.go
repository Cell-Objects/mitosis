package host

import (
	"context"
	"errors"

	"github.com/Cell-Objects/mitosis-go/go/internal/actor"
	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
	wshub "github.com/Cell-Objects/mitosis-go/go/internal/websockets/hub"
)

type Cells interface {
	Route(ctx context.Context, cell string, ws, client uint64) (request uint64, finish func(), err error)
	Output(request uint64, cell string, frames actor.Frames, write, observed option.Opt[uint64]) error
	Gate(ctx context.Context, cell string, ticket actor.GateTicket) error
	Opened(ctx context.Context, cell string, ws uint64, hibernatable bool) error
	Closed(cell string, ws uint64)
}

var ErrRemote = errors.New("WebSocket owner moved off node")

func Actor(handle *actor.Handle) Cells { return handleCells{handle} }

type handleCells struct{ h *actor.Handle }

func (c handleCells) Route(ctx context.Context, cell string, ws, _ uint64) (uint64, func(), error) {
	routed, err := c.h.WebSocketRequest(ctx, cell, ws)
	if err != nil {
		return 0, nil, err
	}
	if _, local := routed.Route.(core.RouteLocal); !local {
		return 0, nil, ErrRemote
	}
	activity := c.h.ActivityFor(routed.Request, cell, option.None[actor.ClientRequestID](), "websocket")
	return routed.Request, activity.Finish, nil
}

func (c handleCells) Output(request uint64, cell string, frames actor.Frames, write, observed option.Opt[uint64]) error {
	return c.h.WsOutput(request, cell, frames, write, observed)
}

func (c handleCells) Gate(ctx context.Context, cell string, ticket actor.GateTicket) error {
	return c.h.DispatchGate(ctx, cell, ticket)
}

func (c handleCells) Opened(ctx context.Context, cell string, ws uint64, hibernatable bool) error {
	kind := core.WebSocketKindRegular
	if hibernatable {
		kind = core.WebSocketKindHibernatable
	}
	return c.h.WebSocketOpened(ctx, cell, ws, kind)
}

func (c handleCells) Closed(cell string, ws uint64) { c.h.WebSocketClosed(cell, ws) }

var errRefused = errors.New("cellobjects could not prove the write behind these frames durable")

type held []*wshub.Batch

func (f held) Emit() {
	for _, b := range f {
		b.Release(nil)
	}
}

func (f held) Refuse() {
	for _, b := range f {
		b.Release(errRefused)
	}
}

func (h *Host) Sockets() actor.Sockets { return sockets{h} }

type sockets struct{ h *Host }

func (s sockets) Close(id uint64, code uint16, reason string) {
	s.h.mu.Lock()
	reserved := closeReservedLocked(s.h.sockets[id], code, reason)
	s.h.mu.Unlock()
	if !reserved {
		s.h.hub.Close(id, code, reason)
	}
}

func (s sockets) CloseScope(cell string, code uint16, reason string) {
	h := s.h
	h.mu.Lock()
	var ids []uint64
	for _, sock := range h.sockets {
		if sock.cell == cell && !closeReservedLocked(sock, code, reason) {
			ids = append(ids, sock.id)
		}
	}
	delete(h.auto, cell)
	delete(h.autoVersion, cell)
	delete(h.engines, cell)
	h.mu.Unlock()
	if code == 1011 {
		h.hub.BreakCell(cell, code, reason)
	}
	for _, id := range ids {
		h.hub.Close(id, code, reason)
	}
	h.hub.CloseCell(cell, code, reason)
}

func (sockets) Unregister(uint64) {}
