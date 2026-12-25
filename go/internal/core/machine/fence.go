package machine

import (
	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/machine/internal/cells"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
)

func (s *step) loseRooms() {
	s.refuseHeld(s.gate.Fence())
	for id, room := range s.cells.All() {
		s.loseRoom(id, room)
	}
}

func (s *step) loseRoom(id core.CellId, room cells.Room) {
	if program, there := room.OnEngine(); there {
		s.stopLost(id, program.Epoch)
	}
	s.refuseAll(id, core.RequestErrorNodeFenced)
	s.requests.RuntimeGone(id)
	fenced := option.Err[core.EvictSuccess](core.EvictError(
		core.EvictErrorCancelled{Cancellation: core.EvictCancellationNodeFenced}))
	switch phase := room.Phase.(type) {
	case cells.Starting:
		s.lateStarts.Set(phase.Op, lateStart{room: id, epoch: phase.Epoch})
	case cells.Publishing:
		s.lateStarts.Set(phase.Op, lateStart{room: id, epoch: phase.Run.Epoch})
	case cells.EnsuringDurability:
		s.tellEvicted(phase.Eviction, fenced)
	case cells.Cleaning:
		switch stop := phase.Stop.(type) {
		case cells.Evict:
			s.tellEvicted(stop.Eviction, fenced)
		case cells.CleanUp, cells.Swap, cells.Reset:
		}
	case cells.Inactive, cells.WaitingActivation, cells.ReadingOwner, cells.ReadingNodeLease, cells.RecoveringOwnerLog,
		cells.WaitingOwnerLogRecovery, cells.ReadingCapacity, cells.WaitingCapacity, cells.Acquiring,
		cells.ReconcilingAcquire, cells.Restoring, cells.Resident, cells.Quiescing, cells.Swapping, cells.Dormant,
		cells.HandingOff, cells.Adopting, cells.Remote, cells.Fenced:
	}
	s.cells.Fence(id)
}

func (s *step) stopLost(id core.CellId, epoch core.Epoch) {
	s.give(core.EffectStopRuntime{Op: s.Op(), Cell: id, Epoch: epoch, Cause: core.StopCauseFence{}})
}

func (s *step) startedTooLate(op core.OpId, result option.Result[option.Unit, core.Failure]) {
	late, some := s.lateStarts.Delete(op)
	if some && result != option.Err[option.Unit](core.FailureDefinite) {
		s.stopLost(late.room, late.epoch)
	}
}
