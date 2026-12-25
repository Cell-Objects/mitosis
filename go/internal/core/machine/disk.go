package machine

import (
	"cmp"
	"slices"

	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/machine/internal/authority"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
)

func (s *step) roomsOnDisk(result option.Result[[]core.LocalCell, core.Failure]) {
	found, ok := result.Get()
	rooms := slices.SortedStableFunc(slices.Values(found), newestFirst)
	switch s.lease.RoomsRead() {
	case authority.NoLocalRead:
	case authority.ReadToConfirm:
		if ok {
			s.confirmRooms(rooms)
		}
	case authority.ReadToResume:
		if ok {
			s.resumeRooms(rooms)
		}
	}
}

func newestFirst(a, b core.LocalCell) int {
	return cmp.Or(cmp.Compare(a.Id, b.Id), cmp.Compare(b.Epoch, a.Epoch))
}

func sameRoom(a, b core.LocalCell) bool { return a.Id == b.Id }

func (s *step) confirmRooms(rooms []core.LocalCell) {
	for _, found := range rooms {
		if _, known := s.cells.Room(found.Id); known {
			continue
		}
		if s.cells.ColdStarts() < s.config.MaxActivations {
			s.must(s.cells.QueueToConfirm(found.Id, option.None[uint64]()), "to confirm the room")
			s.askOwner(found.Id)
		} else {
			s.must(s.cells.QueueToConfirm(found.Id, s.watch(found.Id)), "to queue the room, to confirm it")
		}
	}
}

func (s *step) resumeRooms(rooms []core.LocalCell) {
	rooms = slices.DeleteFunc(rooms, func(found core.LocalCell) bool { return !found.Live })
	rooms = slices.CompactFunc(rooms, sameRoom)
	if uint(len(rooms)) > s.config.MaxResident || s.cells.Len() > 0 {
		return
	}
	for _, found := range rooms {
		if s.cells.ColdStarts() < s.config.MaxActivations {
			s.must(s.cells.QueueToResume(found.Id, found.Epoch, option.None[uint64]()), "to resume the room")
			s.restoreOrWait(found.Id)
		} else {
			s.must(s.cells.QueueToResume(found.Id, found.Epoch, s.watch(found.Id)), "to queue the room, to resume it")
		}
	}
}
