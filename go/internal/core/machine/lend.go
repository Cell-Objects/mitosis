package machine

import (
	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/machine/internal/requests"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
)

func (s *step) lend(request core.RequestId) {
	id, some := s.cells.NextToLend(s.lastWorker, s.requests.Busy)
	if !some {
		s.give(core.EffectCompleteWorker{Request: request})
		return
	}
	room, _ := s.cells.Room(id)
	program, _ := room.Program()
	switch loan := s.requests.Lend(request, id, program.Epoch).(type) {
	case requests.Lent:
		s.keep(id, core.EvictCancellationActivity)
		s.must(s.cells.Answers(id, request, s.time.monoMs), "to lend the room")
		s.lastWorker = option.Some(id)
		s.give(loan.Effect)
	case requests.LoanRefused:
	}
}
