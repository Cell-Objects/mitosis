package machine

import (
	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/machine/internal/cells"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/machine/internal/outputgate"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
)

func (s *step) engineLost(ids []core.CellId) {
	for _, id := range ids {
		if room, _ := s.cells.Room(id); room.EndsWithEngine() {
			s.loseProgram(id)
		}
	}
	s.placeNext()
}

func (s *step) programLost(op core.OpId) {
	id, room, _ := s.cells.WaitsFor(op)
	if startsOrStopsBy(room, op) {
		s.loseProgram(id)
		s.placeNext()
	}
}

func startsOrStopsBy(room cells.Room, op core.OpId) bool {
	switch phase := room.Phase.(type) {
	case cells.Starting:
		return phase.Op == op
	case cells.Publishing:
		return phase.Op == op
	case cells.Cleaning:
		return phase.Op == op
	case cells.Inactive, cells.WaitingActivation, cells.ReadingOwner, cells.ReadingNodeLease, cells.RecoveringOwnerLog,
		cells.WaitingOwnerLogRecovery, cells.ReadingCapacity, cells.WaitingCapacity, cells.Acquiring,
		cells.ReconcilingAcquire, cells.Restoring, cells.Resident, cells.Quiescing, cells.Swapping,
		cells.EnsuringDurability, cells.Dormant, cells.HandingOff, cells.Adopting, cells.Remote, cells.Fenced:
		return false
	}
	panic("machine: unknown Phase")
}

func (s *step) loseProgram(id core.CellId) {
	room, _ := s.cells.Room(id)
	if eviction, leaves := room.Eviction(); leaves {
		s.tellEvicted(eviction, option.Err[core.EvictSuccess](
			core.EvictError(core.EvictErrorFailed{Failure: core.EvictFailureRuntimeStop})))
	}
	_, ran := s.cells.Lost(id)
	s.must(ran, "to end a room that has lost its program")
	s.endedOnAStop(id)
	s.refuseHeld(s.gate.End(id, outputgate.RuntimeOver))
	s.requests.RuntimeGone(id)
	s.refuseAll(id, core.RequestErrorRuntimeFailed)
}

func (s *step) keepRunning() {
	s.lease.StopResuming()
	for id := range s.cells.All() {
		if s.cells.Settle(id) {
			s.refuseAll(id, core.RequestErrorNodeFenced)
			s.cells.Uncall(id)
		}
	}
}
