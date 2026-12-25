package machine

import (
	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/machine/internal/outputgate"
)

func (s *step) answerReady(event core.EventOutput) {
	answer := outputgate.Output{
		Request: event.Request, Channel: event.Channel, Sampled: event.Epoch,
		Shows: outputgate.ShowsOf(event.Position, event.Observed),
	}
	s.followGate(s.gate.Output(s.nextOp, answer, s.standing(event.Request), s.leaseNow()))
}

func (s *step) standing(request core.RequestId) outputgate.Standing {
	id, _ := s.requests.RoomInside(request)
	room, _ := s.cells.Room(id)
	if program, serves := room.Serves(); serves {
		return outputgate.Serving{Room: id, Epoch: program.Epoch}
	}
	return outputgate.NotRunning{}
}

func (s *step) leaseNow() outputgate.Lease {
	if s.mayAct() {
		return outputgate.LeaseHeld
	}
	return outputgate.LeaseOver
}
