package machine

import (
	"slices"
	"strings"

	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/machine/internal/outputgate"
)

func (s *step) newVersion(event core.EventGenerationChanged) {
	if event.Generation <= s.versions.newest(event.Generation) {
		return
	}
	s.versions.add(arrival{
		App: event.Generation >> 32, Id: event.Generation, ChangedMonoMs: s.time.monoMs, MaxAgeMs: event.MaxAgeMs,
		EagerClasses: slices.Compact(slices.Sorted(slices.Values(event.EagerClasses))),
	})
}

func (s *step) renewNext() {
	if len(s.versions.came) == 0 || s.draining || !s.mayAct() {
		return
	}
	for s.cells.Renewing() < s.config.MaxReleases {
		id, some := s.cells.NextToClose(s.closes)
		if !some {
			break
		}
		s.must(s.cells.WaitToSwap(id), "to close the door of the room")
	}
	for passed := 0; passed < busyPassed && s.cells.Renewing() < s.config.MaxReleases; {
		id, some := s.cells.NextToRenew(s.versions.newest)
		if !some {
			break
		}
		if s.quiet(id) {
			s.must(s.cells.WaitToSwap(id), "to renew the room")
		} else {
			s.must(s.cells.PassOver(id), "to pass over a busy room")
			passed++
		}
	}
	swapping := s.cells.Swapping()
	s.tellOfStops(swapping)
	for _, id := range swapping {
		if s.quiet(id) {
			s.stopToRenew(id)
		} else if s.waitedForQuiet(id) {
			s.cutToRenew(id)
		}
	}
}

const busyPassed = 1_000

func (s *step) tellOfStops(swapping []core.CellId) {
	overdue := slices.DeleteFunc(slices.Clone(swapping), func(id core.CellId) bool { return s.quiet(id) || !s.waitedForQuiet(id) })
	for _, id := range append(overdue, s.cells.Overdue(s.overdue)...) {
		if s.cells.StopComes(id) {
			s.give(core.EffectStopComes{Cell: id})
		}
	}
}

func (s *step) stopToRenew(id core.CellId) {
	room, _ := s.cells.Room(id)
	program, _ := room.Program()
	op := s.Op()
	s.must(s.cells.StopForSwap(id, op), "to stop the old version")
	s.followGate(s.gate.End(id, outputgate.RuntimeOver))
	s.give(core.EffectStopRuntime{Op: op, Cell: id, Epoch: program.Epoch, Cause: core.StopCauseSwap{}})
}

func (s *step) cutToRenew(id core.CellId) {
	room, _ := s.cells.Room(id)
	if !s.cells.CutForSwap(id) {
		return
	}
	s.give(core.EffectCancelCellActivity{
		Cell: id, Requests: s.requests.Inside(id), Websockets: liveSockets(room), Alarm: alarmRun(room),
		KeepHibernatable: true,
	})
}

func (s *step) quiet(id core.CellId) bool {
	room, _ := s.cells.Room(id)
	return !s.requests.Busy(id) && !s.gate.Waits(id) && alarmRun(room).IsNone() && room.LiveSockets().Len() == 0
}

func (s *step) closes(version uint64) (all bool, classes []string) {
	return s.missedOne(version, timeIsNearlyOver)
}

func (s *step) overdue(version uint64) (all bool, classes []string) {
	return s.missedOne(version, timeIsOver)
}

func (s *step) missedOne(version uint64, is func(arrival, uint64) bool) (all bool, classes []string) {
	for _, missed := range s.versions.missedBy(version) {
		all = all || is(missed, s.time.monoMs)
		classes = append(classes, missed.EagerClasses...)
	}
	return all, classes
}

func (s *step) doorCloses(id core.CellId) bool {
	all, classes := s.closes(s.versionOf(id))
	return all || slices.Contains(classes, classOf(id))
}

func (s *step) waitedForQuiet(id core.CellId) bool {
	all, classes := s.overdue(s.versionOf(id))
	return all || slices.Contains(classes, classOf(id))
}

func (s *step) versionOf(id core.CellId) uint64 {
	room, _ := s.cells.Room(id)
	program, _ := room.Program()
	return program.Version
}

func classOf(id core.CellId) string {
	class, _, _ := strings.Cut(id, ":")
	return class
}
