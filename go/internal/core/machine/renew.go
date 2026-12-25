package machine

import (
	"cmp"
	"slices"
	"strings"

	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/arith"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/machine/internal/outputgate"
)

func (s *step) newVersion(event core.EventGenerationChanged) {
	next := core.GenerationTargetFacts{
		App: event.Generation >> 32, Id: event.Generation, ChangedMonoMs: s.time.monoMs, MaxAgeMs: event.MaxAgeMs,
		EagerClasses: slices.Compact(slices.Sorted(slices.Values(event.EagerClasses))),
	}
	if next.Id <= s.newest(next.Id).Id {
		return
	}
	all := &s.versions
	all.Current = max(all.Current, next.Id)
	if !all.Dedicated {
		all.ChangedMonoMs, all.MaxAgeMs, all.EagerClasses = next.ChangedMonoMs, next.MaxAgeMs, next.EagerClasses
		return
	}
	others := slices.DeleteFunc(slices.Clone(all.Targets), func(of core.GenerationTargetFacts) bool { return of.App == next.App })
	all.Targets = append(others, next)
	slices.SortFunc(all.Targets, func(a, b core.GenerationTargetFacts) int { return cmp.Compare(a.App, b.App) })
}

func (s *step) renewNext() {
	if s.versions.Current == 0 || s.draining || !s.mayAct() {
		return
	}
	more := arith.SatSubUint(s.config.MaxReleases, s.cells.Renewing())
	for _, id := range s.cells.OldVersions(func(old uint64) uint64 { return s.newest(old).Id }, more) {
		s.must(s.cells.WaitToSwap(id), "to renew the room")
	}
	for _, id := range s.cells.Swapping() {
		switch {
		case s.quiet(id):
			s.stopToRenew(id)
		case s.waitedForQuiet(id):
			s.cutToRenew(id)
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

func (s *step) waitedForQuiet(id core.CellId) bool {
	room, _ := s.cells.Room(id)
	program, _ := room.Program()
	next := s.newest(program.Version)
	class, _, _ := strings.Cut(id, ":")
	return arith.SatSubU64(s.time.monoMs, next.ChangedMonoMs) >= next.MaxAgeMs || slices.Contains(next.EagerClasses, class)
}

func (s *step) newest(version uint64) core.GenerationTargetFacts {
	all := s.versions
	if !all.Dedicated {
		return core.GenerationTargetFacts{
			Id: all.Current, ChangedMonoMs: all.ChangedMonoMs, MaxAgeMs: all.MaxAgeMs, EagerClasses: all.EagerClasses,
		}
	}
	for _, target := range all.Targets {
		if target.App == version>>32 {
			return target
		}
	}
	return core.GenerationTargetFacts{}
}
