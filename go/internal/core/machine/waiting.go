package machine

import (
	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/machine/internal/cells"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
)

func (s *step) setOut(id core.CellId) {
	if s.cells.ColdStarts() < s.config.MaxActivations {
		s.askOwner(id)
		return
	}
	s.must(s.cells.QueueForStart(id, s.watch(id)), "to queue the room for its start")
}

func (s *step) startNext() {
	for s.cells.ColdStarts() < s.config.MaxActivations {
		id, start, some := s.cells.NextToStart()
		if !some {
			return
		}
		if s.unwanted(id) {
			s.settle(id)
			continue
		}
		switch start.(type) {
		case cells.ReadOwner:
			s.askOwner(id)
		case cells.Resume:
			s.restoreOrWait(id)
		}
	}
}

func (s *step) placeNext() {
	for s.hasPlace() {
		id, next, some := s.cells.NextForPlace()
		if !some {
			break
		}
		if s.unwanted(id) {
			s.settle(id)
			continue
		}
		switch next := next.(type) {
		case cells.Claim:
			s.claimOrWait(id, next.Claim, false)
		case cells.Restore:
			s.restore(id)
		}
	}
	s.makeRoom()
}

func (s *step) hasPlace() bool {
	return !s.shedding() && s.cells.InMemory() < s.config.MaxResident
}

func (s *step) watch(id core.CellId) option.Opt[uint64] {
	limit, some := s.config.OperationDeadlineMs.Get()
	if !some {
		return option.None[uint64]()
	}
	timer := s.Timer()
	s.setTimer(core.TimerQueuedActivation{Cell: id, Generation: timer}, limit)
	return option.Some(timer)
}

func (s *step) waitedTooLong(id core.CellId, timer uint64) {
	room, _ := s.cells.Room(id)
	if watch, waits := room.InQueue(); !waits || watch != option.Some(timer) {
		return
	}
	s.refuseAll(id, core.RequestErrorCapacityExhausted)
	if room.StaysInQueue() {
		again, _ := s.watch(id).Get()
		s.must(s.cells.Watch(id, again), "to watch a room in a queue")
		return
	}
	s.cells.Uncall(id)
	s.settle(id)
}

func (s *step) unwanted(id core.CellId) bool {
	room, _ := s.cells.Room(id)
	return !room.Wanted(s.requests.Waits(id))
}

func (s *step) uncalled(id core.CellId) bool {
	room, _ := s.cells.Room(id)
	return !room.Called && !s.requests.Waits(id)
}

func (s *step) settle(id core.CellId) {
	s.must(s.cells.Settle(id), "to settle the room")
}
