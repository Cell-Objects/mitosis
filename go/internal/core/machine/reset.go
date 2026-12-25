package machine

import (
	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/machine/internal/cells"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/machine/internal/outputgate"
)

func (s *step) reset(id core.CellId, epoch core.Epoch) {
	room, _ := s.cells.Room(id)
	if program, serves := room.Serves(); !serves || program.Epoch != epoch {
		return
	}
	s.requests.RuntimeGone(id)
	s.followGate(s.gate.End(id, outputgate.ProofFailed))
	s.cutAlarm(id)
	op := s.Op()
	s.must(s.cells.Reset(id, op), "to reset the room")
	s.give(core.EffectStopRuntime{Op: op, Cell: id, Epoch: epoch, Cause: core.StopCauseReset{}})
}

func (s *step) cutAlarm(id core.CellId) {
	room, _ := s.cells.Room(id)
	firing, runs := room.Alarm.(cells.Firing)
	if !runs {
		return
	}
	s.give(core.EffectAbortAlarm{Op: firing.Op, Cell: id})
	s.alarmFailed(firing.Op)
}
