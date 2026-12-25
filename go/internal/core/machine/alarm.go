package machine

import (
	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/arith"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/machine/internal/cells"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
	"github.com/Cell-Objects/mitosis-go/go/internal/services/wake"
)

type moment struct{ seenMs, monoMs uint64 }

type report struct {
	Alarm   wake.AlarmSnapshot
	Covered bool
}

func (s *step) alarmSeen(event core.EventAlarmObserved) {
	s.at = moment{event.NowMs, event.NowMonoMs}
	id, seen := event.Cell, report{Alarm: event.Alarm, Covered: event.Covered}
	room, _ := s.cells.Room(id)
	if !room.Believes(seen.Alarm) {
		return
	}
	if firing, runs := room.Alarm.(cells.Firing); runs {
		s.stageAlarm(id, room, firing, seen)
		return
	}
	if s.keepsRoom(room, seen) {
		s.keep(id, core.EvictCancellationAlarm)
	}
	s.setAlarm(id, room, seen)
}

func (s *step) keepsRoom(room cells.Room, seen report) bool {
	if _, some := seen.Alarm.AtMs(); s.draining && (!some || seen.Covered) {
		return false
	}
	return !isKnown(room, seen.Alarm)
}

func isKnown(room cells.Room, alarm wake.AlarmSnapshot) bool {
	_, saved := alarm.Source()
	return saved && room.HasAlarm(alarm)
}

func (s *step) stageAlarm(id core.CellId, room cells.Room, firing cells.Firing, seen report) {
	last, some := firing.Staged.Get()
	switch {
	case some && isNewer(last.Alarm, seen.Alarm):
	case !some && room.HasAlarm(seen.Alarm):
		if seen.Covered {
			s.must(s.cells.Cover(id), "to note that the alarm is covered")
		}
	default:
		noted := some && last.Covered && last.Alarm.SameInstallation(seen.Alarm)
		s.must(s.cells.Stage(id, cells.Staged{Alarm: seen.Alarm, Covered: seen.Covered || noted}), "to keep the next alarm")
	}
}

func isNewer(a, b wake.AlarmSnapshot) bool {
	left, savedLeft := a.Source()
	right, savedRight := b.Source()
	return savedLeft && savedRight && left.ID.Compare(right.ID) > 0
}

func (s *step) setAlarm(id core.CellId, room cells.Room, seen report) {
	next := option.None[cells.Armed]()
	if at, some := seen.Alarm.AtMs(); some && at >= 0 {
		next = option.Some(s.timed(id, at, seen.Covered || staysCovered(room, seen.Alarm), 0))
	}
	armed, some := next.Get()
	firing, ran := room.Alarm.(cells.Firing)
	switch {
	case ran:
		s.must(s.cells.AlarmEnded(firing.Op, next), "to end the run of the alarm")
	case some:
		s.must(s.cells.Arm(id, armed), "to set the alarm")
	default:
		s.must(s.cells.Disarm(id), "to take the alarm away")
	}
	if !some {
		s.cells.Uncall(id)
	}
	if noteIsWrong(room, seen.Alarm) {
		s.give(core.EffectReconcileWakeEntry{Cell: id, Alarm: seen.Alarm})
	}
	if source, saved := seen.Alarm.Source(); saved {
		s.cells.SawAlarm(id, source.ID)
	}
}

func staysCovered(room cells.Room, alarm wake.AlarmSnapshot) bool {
	armed, waits := room.Alarm.(cells.Armed)
	return waits && armed.Covered && isKnown(room, alarm)
}

func noteIsWrong(room cells.Room, alarm wake.AlarmSnapshot) bool {
	at, some := alarm.AtMs()
	was, had := room.AlarmAtMs().Get()
	if has := some && at >= 0; has != had || has && at != was {
		return true
	}
	source, saved := alarm.Source()
	switch {
	case !saved:
		return false
	case room.Called && !some:
		return true
	default:
		return room.AlarmSource != option.Some(source.ID) && (some || source.ID.Sequence > 0)
	}
}

func (s *step) alarmRan(event core.EventAlarmFinished) {
	s.at = moment{event.NowMs, event.NowMonoMs}
	id, room, _ := s.cells.WaitsFor(event.Op)
	steps := s.gate.AlarmRan(s.nextOp, event, alarmRun(room))
	if last, some := lastWord(room); some && len(steps) > 0 && !event.Result.IsOk() {
		s.setAlarm(id, room, last)
		return
	}
	s.followGate(steps)
}

func lastWord(room cells.Room) (report, bool) {
	firing, _ := room.Alarm.(cells.Firing)
	last, some := firing.Staged.Get()
	_, leaves := room.Phase.(cells.Quiescing)
	return report(last), some && leaves && room.Believes(last.Alarm)
}

func (s *step) alarmDone(run core.OpId, end report) {
	id, room, _ := s.cells.WaitsFor(run)
	firing, runs := room.Alarm.(cells.Firing)
	if !runs || firing.Op != run {
		return
	}
	if last, some := firing.Staged.Get(); some {
		end = report(last)
	}
	if !room.Believes(end.Alarm) {
		s.alarmFailed(run)
		return
	}
	s.setAlarm(id, room, end)
}

const failedAlarmWaitMs = 500

func (s *step) alarmFailed(run core.OpId) {
	id, _, _ := s.cells.WaitsFor(run)
	if armed, ran := s.cells.AlarmFailed(run); ran {
		s.setAlarmTimer(id, armed.Timer, failedAlarmWaitMs)
	}
}

func (s *step) arm(id core.CellId, atMs int64, covered bool, leastMs uint64) {
	s.must(s.cells.Arm(id, s.timed(id, atMs, covered, leastMs)), "to arm the room")
}

func (s *step) timed(id core.CellId, atMs int64, covered bool, leastMs uint64) cells.Armed {
	timer := s.Timer()
	s.setAlarmTimer(id, timer, max(s.untilMs(atMs), leastMs))
	return cells.Armed{AtMs: atMs, Timer: timer, Covered: covered}
}

func (s *step) untilMs(atMs int64) uint64 {
	if atMs < 0 {
		return 0
	}
	return arith.SatSubU64(uint64(atMs), s.at.seenMs)
}

func (s *step) setAlarmTimer(id core.CellId, timer uint64, inMs uint64) {
	s.give(core.EffectScheduleTimer{
		Timer: core.TimerCellAlarm{Cell: id, Generation: timer}, AtMonoMs: arith.SatAddU64(s.at.monoMs, inMs),
	})
}
