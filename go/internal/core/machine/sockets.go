package machine

import (
	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/machine/internal/cells"
)

func (s *step) socketOpened(id core.CellId, socket core.WebSocketId, kind core.WebSocketKind) {
	if s.lease.Fenced() {
		return
	}
	if _, known := s.cells.Room(id); !known {
		return
	}
	if kind == core.WebSocketKindOutbound && !s.mayCallOut(id) {
		s.closeSocket(id, socket)
		return
	}
	switch opened := s.cells.OpenSocket(id, socket, kind).(type) {
	case cells.Kept:
		if opened.CallsOffEviction && !s.draining {
			s.callOff(id, core.EvictCancellationActivity)
		}
	case cells.NotRunning:
		s.closeSocket(id, socket)
	case cells.UnknownRoom:
	}
}

func (s *step) mayCallOut(id core.CellId) bool {
	room, _ := s.cells.Room(id)
	_, stays := room.Phase.(cells.Resident)
	if _, serves := room.Serves(); serves && !stays {
		return false
	}
	has := uint(room.LiveSockets().Outbound())
	if has >= s.config.MaxOutboundWebsockets {
		return false
	}
	return has > 0 || s.config.MayPinOutbound(s.cells.HeldByOutbound())
}

func (s *step) hasSleepingSockets(id core.CellId) bool {
	room, _ := s.cells.Room(id)
	return room.Asleep.Len() > 0
}

func (s *step) closeSocket(id core.CellId, socket core.WebSocketId) {
	s.give(core.EffectCloseWebSocket{Cell: id, Websocket: socket})
}

func (s *step) socketClosed(id core.CellId, socket core.WebSocketId) {
	s.cells.CloseSocket(id, socket)
	s.makeRoom()
}
