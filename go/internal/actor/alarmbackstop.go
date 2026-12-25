package actor

import (
	"errors"

	"github.com/Cell-Objects/mitosis-go/go/internal/core/arith"
)

var ErrAlarmNotAdmitted = errors.New("the engine did not admit the alarm run")

var ErrAlarmEngineLost = errors.New("the alarm run's engine died")

const (
	stopGraceMs    = 2_000
	refusedFirstMs = 2_000
	deathFirstMs   = 2_000
	pauseLookMs    = 250
)

const DefaultAlarmDeathPauseMaxMs = 64_000

func deathPause(deaths uint32, longestMs uint64) uint64 {
	if deaths == 0 {
		return 0
	}
	if longestMs == 0 {
		longestMs = DefaultAlarmDeathPauseMaxMs
	}
	return min(arith.SatMulU64(deathFirstMs, uint64(1)<<min(deaths-1, 32)), longestMs)
}

type alarmBackstop struct {
	deadlineMs, budgetMs, giveUpMs uint64
	firstMs, dispatchedMs          uint64
	refused                        bool

	aborted    bool
	abortedMs  uint64
	awakeMs    uint64
	sent       bool
	ownAbortMs uint64
}

func newAlarmBackstop(nowMs, deadlineMs, handlerBudgetMs, alarmRunMs, bucketCeilingMs uint64) *alarmBackstop {
	deadlineMs = max(deadlineMs, 1)
	grace := min(stopGraceMs, deadlineMs/2)
	return &alarmBackstop{
		deadlineMs: deadlineMs, budgetMs: max(alarmRunMs, handlerBudgetMs),
		giveUpMs: max(deadlineMs, arith.SatAddU64(grace, bucketCeilingMs)),
		firstMs:  nowMs, dispatchedMs: nowMs,
	}
}

func (b *alarmBackstop) longestMs() uint64 {
	return arith.SatAddU64(b.budgetMs, arith.SatMulU64(b.deadlineMs, 2))
}

func (b *alarmBackstop) neverAdmitted(nowMs uint64) bool {
	b.refused = true
	return arith.SatSubU64(nowMs, b.firstMs) >= b.longestMs()
}

func (b *alarmBackstop) sentAgain(nowMs uint64) { b.refused, b.dispatchedMs = false, nowMs }

func (b *alarmBackstop) wait() uint64 {
	if b.aborted && b.awakeMs < b.giveUpMs {
		return max(min(b.deadlineMs, b.giveUpMs-b.awakeMs), 1)
	}
	return b.deadlineMs
}

type backstopStep uint8

const (
	backstopWait backstopStep = iota
	backstopAbort
	backstopGiveUp
	backstopRelay
)

func (b *alarmBackstop) after(nowMs, waitedMs uint64, stopAskedMs uint64, stopAsked bool) backstopStep {
	if b.aborted {
		b.awakeMs = arith.SatAddU64(b.awakeMs, waitedMs)
	}
	own := !b.refused && arith.SatSubU64(nowMs, b.dispatchedMs) >= b.longestMs()
	relay := false
	if !b.aborted && (own || stopAsked) {
		b.aborted, b.abortedMs = true, nowMs
		if stopAsked {
			b.abortedMs, relay = min(stopAskedMs, nowMs), true
		}
	} else if b.aborted && b.awakeMs >= b.giveUpMs {
		return backstopGiveUp
	}
	if own && (!b.sent || arith.SatSubU64(nowMs, b.ownAbortMs) >= b.deadlineMs) {
		b.sent, b.ownAbortMs = true, nowMs
		return backstopAbort
	}
	if relay {
		return backstopRelay
	}
	return backstopWait
}

func (b *alarmBackstop) refusedPause(refused int) uint64 {
	return min(arith.SatMulU64(refusedFirstMs, uint64(1)<<min(refused-1, 32)), b.deadlineMs)
}
