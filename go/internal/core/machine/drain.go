package machine

import (
	"slices"

	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/machine/internal/cells"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
)

func (s *step) giveAllAway() {
	s.draining = true
	for _, id := range s.cells.Swapping() {
		s.askToLeave(id)
	}
	s.closeLeftOver()
	s.leaveNext()
}

func (s *step) closeLeftOver() {
	for id, room := range s.cells.All() {
		_, runs := room.Program()
		_, sleeps := room.Phase.(cells.Dormant)
		if room.Asleep.Len() > 0 && !runs && (!sleeps || room.OwesRestore()) {
			s.closeAsleep(id)
		}
	}
}

func (s *step) endedOnAStop(id core.CellId) {
	if s.draining && s.hasSleepingSockets(id) {
		s.closeAsleep(id)
	}
}

func (s *step) leaveNext() {
	if !s.draining {
		return
	}
	for _, id := range s.cells.Quiescing() {
		s.evict(id, true)
	}
	for s.mayMoveMore() {
		id, some := s.cells.NextBrokerToRelease()
		if !some {
			break
		}
		s.closeAsleep(id)
		s.giveUpOwnership(id)
	}
	for s.mayMoveMore() {
		id, some := s.cells.NextToDrain()
		if !some {
			break
		}
		s.askToLeave(id)
		s.evict(id, true)
	}
	for s.mayMoveMore() {
		id, some := s.cells.NextToRelease()
		if !some {
			break
		}
		s.closeAsleep(id)
		s.giveUpOwnership(id)
	}
}

func (s *step) mayMoveMore() bool { return s.cells.Moving() < s.config.MaxReleases }

func (s *step) askToLeave(id core.CellId) {
	room, _ := s.cells.Room(id)
	inside := s.requests.Inside(id)
	s.must(s.cells.Quiesce(id), "to ask the room to leave")
	s.followGate(s.gate.Cut(id))
	s.give(core.EffectCancelCellActivity{
		Cell: id, Requests: inside, Websockets: allSockets(room), Alarm: alarmRun(room),
	})
}

func (s *step) closeAsleep(id core.CellId) {
	room, _ := s.cells.Room(id)
	if sockets := allSockets(room); len(sockets) > 0 {
		s.give(core.EffectCancelCellActivity{Cell: id, Requests: []core.RequestId{}, Websockets: sockets})
	}
}

func (s *step) giveUpOwnership(id core.CellId) {
	op := s.Op()
	epoch, ok := s.cells.Release(id, op)
	s.must(ok, "to give the room up")
	s.give(core.EffectReleaseOwner{Op: op, Cell: id, Epoch: epoch})
}

func allSockets(room cells.Room) []core.WebSocketId {
	sockets := slices.AppendSeq(liveSockets(room), room.Asleep.All())
	slices.Sort(sockets)
	return sockets
}

func liveSockets(room cells.Room) []core.WebSocketId {
	sockets := []core.WebSocketId{}
	for socket := range room.LiveSockets().All() {
		sockets = append(sockets, socket)
	}
	return sockets
}

func alarmRun(room cells.Room) option.Opt[core.OpId] {
	if firing, runs := room.Alarm.(cells.Firing); runs {
		return option.Some(firing.Op)
	}
	return option.None[core.OpId]()
}
