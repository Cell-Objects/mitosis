package machine

import (
	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/machine/internal/outputgate"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/machine/internal/requests"
)

func (s *step) proveSaves(id core.CellId) {
	room, _ := s.cells.Room(id)
	if program, upTo, some := room.Unproven(); some {
		s.followGate(s.gate.ProveSaves(s.nextOp, id, program.Epoch, upTo))
	}
}

func (s *step) followGate(steps []outputgate.Step) {
	for _, next := range steps {
		switch next := next.(type) {
		case outputgate.AskStored:
			s.must(next.Op == s.Op(), "to use the number that it was given")
			s.give(core.EffectAwaitDurable{Op: next.Op, Cell: next.Room, Epoch: next.Epoch, Position: next.Position})
		case outputgate.Release:
			s.answerLeaves(next)
		case outputgate.AskOwner:
			s.give(core.EffectVerifyOwnership{Op: next.Op, Cell: next.Room, Epoch: next.Epoch})
		case outputgate.SavesProven:
			s.savesProven(next.Room, next.Position)
		case outputgate.Reset:
			s.reset(next.Room, next.Epoch)
		case outputgate.AlarmDone:
			s.alarmDone(next.Run, report{Alarm: next.Alarm, Covered: next.Covered})
		case outputgate.AlarmFailed:
			s.alarmFailed(next.Run)
		}
	}
}

func (s *step) answerLeaves(release outputgate.Release) {
	if request, last := release.Last(); last {
		if over, ended := s.requests.HeldAnswerLeft(request, false).(requests.Ended); ended {
			s.cells.Answered(over.Room, request, s.time.monoMs)
			s.makeRoom()
		}
	}
	s.give(release.Effect())
}

func (s *step) refuseHeld(steps []outputgate.Step) {
	for _, next := range steps {
		if release, ok := next.(outputgate.Release); ok {
			s.give(release.Effect())
		}
	}
}
