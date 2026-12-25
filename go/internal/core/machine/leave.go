package machine

import (
	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/machine/internal/cells"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/machine/internal/outputgate"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
)

func (s *step) askedToEvict(request core.RequestId, id core.CellId) {
	room, _ := s.cells.Room(id)
	switch {
	case !s.lease.ReadyToServe(s.now(), s.config.RequireNodeLease, len(s.cells.Resuming())),
		!s.lease.OwnershipConfirmed(len(s.cells.Confirming())):
		s.refuseToEvict(request, core.EvictRefusalNodeUnavailable)
		return
	case s.inUse(id, room):
		s.refuseToEvict(request, core.EvictRefusalCellActive)
		return
	}
	switch on := room.OnEvict(s.requests.Waits(id)).(type) {
	case cells.NotInMemory:
		s.admitToEvict(request, core.EvictionAdmissionAbsent)
	case cells.Leaves:
		s.admitToEvict(request, core.EvictionAdmissionPending)
		s.must(s.cells.TellWhenEvicted(on.Op, request), "to note who asked for the eviction")
	case cells.MayLeave:
		if why, stays := s.whyItStays(id, room).Get(); stays {
			s.refuseToEvict(request, why)
			return
		}
		s.admitToEvict(request, core.EvictionAdmissionPending)
		s.must(s.cells.TellWhenEvicted(s.beginToLeave(id, false), request), "to note who asked for the eviction")
	case cells.InBetween:
		s.refuseToEvict(request, core.EvictRefusalCellTransitioning)
	}
}

func (s *step) admitToEvict(request core.RequestId, how core.EvictionAdmission) {
	s.give(core.EffectEvictionAdmission{Request: request, Result: option.Ok[core.EvictError](how)})
}

func (s *step) refuseToEvict(request core.RequestId, why core.EvictRefusal) {
	refused := option.Err[core.EvictionAdmission](core.EvictError(core.EvictErrorRefused{Refusal: why}))
	s.give(core.EffectEvictionAdmission{Request: request, Result: refused})
}

func (s *step) savesChecked(op core.OpId, proven bool, orWhy core.EvictFailure) {
	id, room, _ := s.cells.WaitsFor(op)
	leaving, waits := room.Phase.(cells.EnsuringDurability)
	if !waits || leaving.Op != op {
		return
	}
	if !proven {
		s.unprovenStays(op, id, orWhy)
		return
	}
	stop := s.Op()
	s.must(s.cells.EvictionProven(op, stop), "to stop a room that leaves")
	s.followGate(s.gate.End(id, outputgate.RuntimeOver))
	s.give(core.EffectStopRuntime{
		Op: stop, Cell: id, Epoch: leaving.Run.Epoch, Cause: core.StopCauseEvict{Rebalance: leaving.Eviction.Rebalance},
		Bounded: !s.draining,
	})
}

func (s *step) unprovenStays(op core.OpId, id core.CellId, why core.EvictFailure) {
	eviction, ok := s.cells.EvictionRefused(op, s.time.monoMs)
	s.must(ok, "to keep a room whose saves are not proven")
	s.serveOn(id)
	s.tellEvicted(eviction, option.Err[core.EvictSuccess](core.EvictError(core.EvictErrorFailed{Failure: why})))
	if !s.requests.Waits(id) || s.draining {
		return
	}
	s.renewNext()
	room, _ := s.cells.Room(id)
	if _, serves := room.Phase.(cells.Resident); serves {
		s.letAllIn(id)
	}
}

func (s *step) stopped(op core.OpId) {
	id, room, _ := s.cells.WaitsFor(op)
	stopping, waits := room.Phase.(cells.Cleaning)
	if !waits || stopping.Op != op {
		return
	}
	switch stop := stopping.Stop.(type) {
	case cells.Evict:
		s.tellEvicted(stop.Eviction, option.Ok[core.EvictError](core.EvictSuccessEvicted))
		s.leftMemory(op, id, stop.Eviction.Rebalance)
	case cells.Swap:
		s.stoppedToRenew(op, id, stopping.Run.Epoch)
	case cells.CleanUp:
		s.sleeps(op)
		s.refuseAll(id, core.RequestErrorPublishFailed)
	case cells.Reset:
		s.sleeps(op)
		s.endedOnAStop(id)
		s.refuseAll(id, core.RequestErrorDurabilityUnproven)
	}
	s.placeNext()
	s.shedMore()
	s.evictIdle(s.time.monoMs)
}

func (s *step) sleeps(op core.OpId) {
	_, ok := s.cells.Stopped(op)
	s.must(ok, "to let the room sleep")
}

func (s *step) leftMemory(op core.OpId, id core.CellId, giveAway bool) {
	if s.requests.Waits(id) && !(s.draining && giveAway) {
		s.setOut(id)
		return
	}
	s.sleeps(op)
	if !giveAway {
		return
	}
	if s.hasSleepingSockets(id) {
		if !s.draining && !s.shedding() {
			return
		}
		s.closeAsleep(id)
	}
	s.giveUpOwnership(id)
}

func (s *step) stoppedToRenew(op core.OpId, id core.CellId, epoch core.Epoch) {
	next := s.Op()
	if s.draining {
		s.must(s.cells.CleanUpInstead(op, next), "to close the database of a room")
		s.give(core.EffectStopRuntime{Op: next, Cell: id, Epoch: epoch, Cause: core.StopCauseCleanup{}})
		return
	}
	s.must(s.cells.StartAgain(op, next), "to start the new version")
	s.give(core.EffectStartRuntime{Op: next, Cell: id, Epoch: epoch})
}

func (s *step) stopGivenUp(op core.OpId, why core.EvictError) {
	id, room, _ := s.cells.WaitsFor(op)
	stopping, waits := room.Phase.(cells.Cleaning)
	if !waits || stopping.Op != op {
		return
	}
	start := s.Op()
	eviction, ok := s.cells.EvictionStopFailed(op, start, s.time.monoMs)
	s.must(ok, "to start a room again whose stop was given up")
	s.tellEvicted(eviction, option.Err[core.EvictSuccess](why))
	s.give(core.EffectStartRuntime{Op: start, Cell: id, Epoch: stopping.Run.Epoch})
}
