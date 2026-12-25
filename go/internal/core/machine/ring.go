package machine

import (
	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/machine/internal/cells"
)

const lookAgainMs = 100

func (s *step) alarmDue(id core.CellId, timer uint64, at moment) {
	s.at = at
	room, _ := s.cells.Room(id)
	armed, waits := room.Alarm.(cells.Armed)
	if !s.mayAct() || !waits || armed.Timer != timer {
		return
	}
	if early := s.untilMs(armed.AtMs); early > 0 {
		s.setAlarmTimer(id, timer, early)
		return
	}
	meets := room.OnAlarm()
	if s.draining {
		meets = room.OnAlarmWhenNodeStops()
	}
	switch meets := meets.(type) {
	case cells.RunsNow:
		if meets.Leaving {
			s.callOff(id, core.EvictCancellationAlarm)
		}
		s.runAlarm(id, armed)
	case cells.StartsFirst:
		s.wake(id)
		s.setAlarmTimer(id, timer, lookAgainMs)
	case cells.WaitsForPhase:
		s.setAlarmTimer(id, timer, lookAgainMs)
	case cells.NotOurs:
		s.must(s.cells.Disarm(id), "to forget the alarm")
	}
}

func (s *step) runAlarm(id core.CellId, armed cells.Armed) {
	room, _ := s.cells.Room(id)
	program, _ := room.Program()
	op := s.Op()
	s.must(s.cells.Fire(id, op), "to run the alarm")
	s.give(core.EffectFireAlarm{Op: op, Cell: id, Epoch: program.Epoch, ScheduledMs: armed.AtMs})
}

func (s *step) noteFound(id core.CellId, scope core.WakeHintScope) {
	room, _ := s.cells.Room(id)
	switch {
	case !s.mayAct() || s.draining || room.MovesAway():
	case scope == core.WakeHintScopeOwned && !room.OwnHint():
	default:
		s.wake(id)
	}
}

func (s *step) wake(id core.CellId) {
	room, _ := s.cells.Room(id)
	s.must(s.cells.Call(id), "to wake the room")
	if room.MaySetOut() {
		s.setOut(id)
	}
}
