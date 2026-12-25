package machine

import (
	"slices"

	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/arith"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/machine/internal/cells"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
)

func (s *step) evict(id core.CellId, giveAway bool) bool {
	room, _ := s.cells.Room(id)
	_, runs := room.Program()
	_, leaves := room.Phase.(cells.EnsuringDurability)
	if !runs || leaves || s.whyItStays(id, room).IsSome() {
		return false
	}
	s.beginToLeave(id, giveAway)
	return true
}

func (s *step) whyItStays(id core.CellId, room cells.Room) option.Opt[core.EvictRefusal] {
	switch {
	case s.hasRoomToSpare() && s.alarmIsNear(room):
		return option.Some(core.EvictRefusalAlarmImminent)
	case s.inUse(id, room):
		return option.Some(core.EvictRefusalCellActive)
	case !s.alarmCanWait(room):
		return option.Some(core.EvictRefusalAlarmUncovered)
	case !s.mayEvict(id):
		return option.Some(core.EvictRefusalConcurrencyLimit)
	}
	return option.None[core.EvictRefusal]()
}

func (s *step) beginToLeave(id core.CellId, giveAway bool) core.OpId {
	room, _ := s.cells.Room(id)
	program, _ := room.Program()
	op := s.Op()
	s.must(s.cells.BeginEviction(id, op, giveAway), "to evict the room")
	s.give(core.EffectEnsureDurable{Op: op, Cell: id, Epoch: program.Epoch, Revocable: !s.draining})
	return op
}

func (s *step) inUse(id core.CellId, room cells.Room) bool {
	return s.requests.Busy(id) || room.LiveSockets().Len() > 0
}

func (s *step) hasRoomToSpare() bool {
	return !s.shedding() && !s.draining && s.cells.WaitForPlace() == 0
}

func (s *step) alarmIsNear(room cells.Room) bool {
	atMs, some := room.AlarmAtMs().Get()
	return some && atMs >= 0 && arith.SatSubU64(uint64(atMs), s.time.seenMs) <= s.config.AlarmResidentMs
}

func (s *step) mayEvict(id core.CellId) bool {
	if !s.draining {
		return s.cells.Evicting() < s.config.MaxEvictions
	}
	return s.cells.Evicting() < max(s.config.MaxReleases, s.config.MaxEvictions) &&
		(s.cells.Moving() < s.config.MaxReleases || slices.Contains(s.cells.Quiescing(), id))
}

func (s *step) alarmCanWait(room cells.Room) bool {
	switch alarm := room.Alarm.(type) {
	case cells.NoAlarm:
		return true
	case cells.Armed:
		return alarm.Covered
	case cells.Firing:
		return false
	}
	panic("machine: unknown Alarm")
}

func (s *step) makeRoom() {
	leaving := s.cells.Evicting()
	if s.shedding() || s.cells.WaitForPlace() <= leaving || leaving >= s.config.MaxEvictions {
		return
	}
	if id, some := s.cells.ToShed(s.requests.Busy); some {
		s.evict(id, s.givesAwayOnEvict() && (s.draining || !s.hasSleepingSockets(id)))
	}
}

func (s *step) callOff(id core.CellId, why core.EvictCancellation) {
	s.must(s.keep(id, why), "to keep the room")
}

func (s *step) keep(id core.CellId, why core.EvictCancellation) bool {
	eviction, leaves := s.cells.StayAfterAll(id)
	if leaves {
		s.tellEvicted(eviction, option.Err[core.EvictSuccess](core.EvictError(core.EvictErrorCancelled{Cancellation: why})))
		s.serveOn(id)
		if !s.draining {
			s.letAllIn(id)
		}
	}
	return leaves
}

func (s *step) serveOn(id core.CellId) {
	s.gate.EvictionCalledOff(id)
	s.proveSaves(id)
}

func (s *step) tellEvicted(eviction cells.Eviction, result option.Result[core.EvictSuccess, core.EvictError]) {
	for _, request := range eviction.Notify {
		s.give(core.EffectEvictionFinished{Request: request, Result: result})
	}
}
