package cellhost

import (
	"context"
	"fmt"

	"github.com/Cell-Objects/mitosis-go/go/internal/actor"
	"github.com/Cell-Objects/mitosis-go/go/internal/engine/conn"
	"github.com/Cell-Objects/mitosis-go/go/internal/engine/wire"
)

const (
	KindWsState        Kind = 103
	KindWsAutoResponse Kind = 104
	KindWsTaken        Kind = 107
)

func (h *Host) OnEnd(id uint64, ended func(leaving bool)) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	r := h.requests[id]
	if r == nil {
		return false
	}
	r.ends = append(r.ends, ended)
	return true
}

func (h *Host) Track(cell string, id uint64) (*conn.Node, uint64, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	c := h.cells[cell]
	switch {
	case c == nil || c.phase != phasePublished:
		return nil, 0, fmt.Errorf("%w: %s", ErrNotResident, cell)
	case h.requests[id] != nil:
		return nil, 0, fmt.Errorf("request id %d is in use", id)
	}
	h.admitLocked(c, c.node, id)
	return c.node, c.epoch, nil
}

func (h *Host) Untrack(id uint64) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if r := h.requests[id]; r != nil {
		h.dropLocked(r)
	}
}

func (h *Host) Holds(id uint64) func(ctx context.Context, handler error) error {
	h.mu.Lock()
	var holds []func(context.Context) error
	if r := h.requests[id]; r != nil {
		holds, r.holds = r.holds, nil
		if c := r.cell; c != nil {
			holds = append(holds, func(ctx context.Context) error { return h.gate(ctx, c) })
		}
	}
	h.mu.Unlock()
	return func(ctx context.Context, handler error) error {
		for _, wait := range holds {
			if err := wait(ctx); err != nil {
				return &NoteError{Err: err, Handler: handler}
			}
		}
		return nil
	}
}

func (h *Host) Opened(cell string, epoch uint64) (*conn.Node, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	c, err := h.lookup(cell, epoch)
	if err != nil {
		return nil, err
	}
	if c.phase != phaseOpen && c.phase != phasePublished {
		return nil, fmt.Errorf("%w: %s is not open", ErrNotResident, cell)
	}
	return c.node, nil
}

func (h *Host) EventTicket(e *Event, t *wire.Ticket) (actor.GateTicket, error) {
	h.mu.Lock()
	c := h.cells[e.Message.GetCell()]
	here := c != nil && c.node == e.Node && c.epoch == e.Message.GetEpoch()
	h.mu.Unlock()
	if !here {
		return actor.GateTicket{}, fmt.Errorf("%w: %s", ErrNotResident, e.Message.GetCell())
	}
	return h.ticket(c, t)
}
