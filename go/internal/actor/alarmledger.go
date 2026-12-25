package actor

import (
	"log/slog"
	"slices"
	"sync"

	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/arith"
)

type AlarmStopReason uint8

const (
	alarmNotStopped AlarmStopReason = iota
	AlarmStopReset
	AlarmStopDrain
	AlarmStopBudget
	AlarmStopEngineLost
)

func (r AlarmStopReason) String() string {
	switch r {
	case AlarmStopReset:
		return "reset"
	case AlarmStopDrain:
		return "drain"
	case AlarmStopBudget:
		return "budget"
	case AlarmStopEngineLost:
		return "engine_lost"
	case alarmNotStopped:
		return "none"
	}
	return "none"
}

type AlarmCounts struct {
	Started, FinishedOK, FinishedFailed, RanLong uint64
	StoppedOnReset, StoppedOnDrain               uint64
	AbortResent, AnswerLost                      uint64
	SecondCopies, BesideStopping                 uint64
	LongestMs, LongestStopMs                     uint64
}

const defaultAlarmSummaryMs uint64 = 3_600_000

type AlarmLedger struct {
	clock   Clock
	log     *slog.Logger
	everyMs uint64

	mu          sync.Mutex
	running     map[string][]alarmCopy
	counts      AlarmCounts
	deaths      map[string]uint32
	summarized  bool
	lastSummary uint64
}

type alarmCopy struct {
	op              core.OpId
	startedMs       uint64
	stop            AlarmStopReason
	stopAskedMonoMs uint64
}

func NewAlarmLedger(clock Clock, log *slog.Logger, summaryMs uint64) *AlarmLedger {
	if summaryMs == 0 {
		summaryMs = defaultAlarmSummaryMs
	}
	return &AlarmLedger{clock: clock, log: log, everyMs: summaryMs, running: map[string][]alarmCopy{}}
}

func (l *AlarmLedger) CopyStarted(cell string, op core.OpId) {
	now := l.clock.MonoMs()
	l.mu.Lock()
	defer l.mu.Unlock()
	l.counts.Started++
	copies := l.running[cell]
	other := slices.IndexFunc(copies, func(c alarmCopy) bool { return c.stop == alarmNotStopped })
	switch {
	case other >= 0:
		l.counts.SecondCopies++
		l.log.Error("a second copy of a cell's alarm started while the first still ran and nothing had told it to stop",
			"event", "alarm_second_copy", "cell", cell, "op", op, "other_op", copies[other].op,
			"other_running_ms", arith.SatSubU64(now, copies[other].startedMs))
	case len(copies) > 0:
		l.counts.BesideStopping++
		l.log.Info("an alarm copy started while an earlier copy, already told to stop, was still ending",
			"event", "alarm_copy_beside_stopping", "cell", cell, "op", op, "other_op", copies[0].op,
			"stop_asked_ms_ago", arith.SatSubU64(now, copies[0].stopAskedMonoMs))
	default:
		l.log.Debug("alarm copy started", "event", "alarm_copy_started", "cell", cell, "op", op)
	}
	l.running[cell] = append(copies, alarmCopy{op: op, startedMs: now})
	l.summarize(now)
}

func (l *AlarmLedger) StopAsked(cell string, op core.OpId, reason AlarmStopReason) {
	now := l.clock.MonoMs()
	l.mu.Lock()
	defer l.mu.Unlock()
	for i := range l.running[cell] {
		copy := &l.running[cell][i]
		if copy.op != op || copy.stop != alarmNotStopped {
			continue
		}
		copy.stop, copy.stopAskedMonoMs = reason, now
		switch reason {
		case AlarmStopReset:
			l.counts.StoppedOnReset++
		case AlarmStopDrain:
			l.counts.StoppedOnDrain++
		case AlarmStopBudget, AlarmStopEngineLost, alarmNotStopped:
		}
		return
	}
}

func (l *AlarmLedger) StopAskedAt(cell string, op core.OpId) (ms uint64, asked bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, copy := range l.running[cell] {
		if copy.op == op && copy.stop != alarmNotStopped {
			return copy.stopAskedMonoMs, true
		}
	}
	return 0, false
}

func (l *AlarmLedger) StopReasonOf(cell string, op core.OpId) AlarmStopReason {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, copy := range l.running[cell] {
		if copy.op == op {
			return copy.stop
		}
	}
	return alarmNotStopped
}

func (l *AlarmLedger) EngineLost(cell string) {
	now := l.clock.MonoMs()
	l.mu.Lock()
	defer l.mu.Unlock()
	for i := range l.running[cell] {
		if copy := &l.running[cell][i]; copy.stop == alarmNotStopped {
			copy.stop, copy.stopAskedMonoMs = AlarmStopEngineLost, now
		}
	}
}

func (l *AlarmLedger) CopyEnded(cell string, op core.OpId, ok bool) {
	now := l.clock.MonoMs()
	l.mu.Lock()
	defer l.mu.Unlock()
	copies := l.running[cell]
	index := slices.IndexFunc(copies, func(c alarmCopy) bool { return c.op == op })
	if index < 0 {
		return
	}
	ended := copies[index]
	if copies = slices.Delete(copies, index, index+1); len(copies) == 0 {
		delete(l.running, cell)
	} else {
		l.running[cell] = copies
	}
	if ok {
		l.counts.FinishedOK++
	} else {
		l.counts.FinishedFailed++
	}
	ran := arith.SatSubU64(now, ended.startedMs)
	l.counts.LongestMs = max(l.counts.LongestMs, ran)
	if ended.stop != alarmNotStopped {
		took := arith.SatSubU64(now, ended.stopAskedMonoMs)
		l.counts.LongestStopMs = max(l.counts.LongestStopMs, took)
		l.log.Info("an alarm copy told to stop has ended", "event", "alarm_stopped_copy_ended",
			"cell", cell, "op", op, "ran_ms", ran, "stop", ended.stop.String(), "stop_took_ms", took, "ok", ok)
	} else {
		l.log.Debug("alarm copy ended", "event", "alarm_copy_ended", "cell", cell, "op", op, "ran_ms", ran, "ok", ok)
	}
	l.summarize(now)
}

func (l *AlarmLedger) RanLong() { l.count(&l.counts.RanLong) }

func (l *AlarmLedger) AbortResent() { l.count(&l.counts.AbortResent) }

func (l *AlarmLedger) AnswerLost() { l.count(&l.counts.AnswerLost) }

func (l *AlarmLedger) count(counter *uint64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	*counter++
}

func (l *AlarmLedger) Counts() (counts AlarmCounts, running int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.counts, l.runningNow()
}

func (l *AlarmLedger) runningNow() int {
	running := 0
	for _, copies := range l.running {
		running += len(copies)
	}
	return running
}

func (l *AlarmLedger) summarize(now uint64) {
	if !l.summarized {
		l.summarized, l.lastSummary = true, now
		return
	}
	if arith.SatSubU64(now, l.lastSummary) < l.everyMs {
		return
	}
	l.lastSummary = now
	flight := "held"
	if l.counts.SecondCopies > 0 {
		flight = "BROKEN"
	}
	l.log.Info("alarm summary", "event", "alarm_summary", "single_flight", flight, "running", l.runningNow(), "counts", l.counts)
}

func (l *AlarmLedger) EngineDeaths(cell string) uint32 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.deaths[cell]
}

func (l *AlarmLedger) RunEnded(cell string, engineDied bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if !engineDied {
		delete(l.deaths, cell)
		return
	}
	if l.deaths == nil {
		l.deaths = map[string]uint32{}
	}
	l.deaths[cell]++
}

func (l *AlarmLedger) ForgetDeaths(cell string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	delete(l.deaths, cell)
}
