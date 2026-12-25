package actor

import (
	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
)

type wsGate struct{ barriers []*wsBarrier }

type wsVerdict uint8

const (
	wsWaiting wsVerdict = iota
	wsProven
	wsFailed
)

type wsBarrier struct {
	request uint64
	verdict wsVerdict
	frames  Frames
}

func (a *Actor) handleWsOutput(m MsgWsOutput) {
	gate := a.wsGates[m.Cell]
	if gate == nil {
		gate = &wsGate{}
		a.wsGates[m.Cell] = gate
	}
	gate.barriers = append(gate.barriers, &wsBarrier{request: m.Request, frames: m.Frames})
	a.wsHeld[heldKey{request: m.Request, channel: core.ChannelWsHibernatable}] = m.Cell
	a.driveOutput(m.Request, GateTicket{Channel: core.ChannelWsHibernatable, Position: m.WritePosition, Observed: m.Observed})
	m.Reply.Send(option.Unit{})
}

func (a *Actor) wsRelease(key heldKey, ok bool) {
	cell := a.wsHeld[key]
	delete(a.wsHeld, key)
	gate := a.wsGates[cell]
	if gate == nil {
		return
	}
	for _, barrier := range gate.barriers {
		if barrier.request == key.request && barrier.verdict == wsWaiting {
			barrier.verdict = wsFailed
			if ok {
				barrier.verdict = wsProven
			}
			break
		}
	}
	if !ok {
		a.breakWsGate(cell)
		return
	}
	for len(gate.barriers) > 0 && gate.barriers[0].verdict == wsProven {
		front := gate.barriers[0]
		gate.barriers = gate.barriers[1:]
		front.frames.Emit()
	}
	if len(gate.barriers) == 0 {
		delete(a.wsGates, cell)
	}
}

func (a *Actor) breakWsGate(cell string) {
	gate := a.wsGates[cell]
	if gate == nil {
		return
	}
	delete(a.wsGates, cell)
	for key, owner := range a.wsHeld {
		if owner == cell {
			delete(a.wsHeld, key)
		}
	}
	a.opts.Sockets.CloseScope(cell, 1011, "durability unproven")
	for _, barrier := range gate.barriers {
		barrier.frames.Refuse()
	}
}
