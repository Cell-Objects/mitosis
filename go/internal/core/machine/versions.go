package machine

import (
	"cmp"
	"slices"

	"github.com/Cell-Objects/mitosis-go/go/internal/core/arith"
)

type versions struct {
	Dedicated bool
	came      []arrival
}

type arrival struct {
	App, Id, ChangedMonoMs, MaxAgeMs uint64
	EagerClasses                     []string
}

func (v *versions) add(next arrival) {
	from, to := v.of(next.Id)
	oldest := from
	for at := from; at < to; at++ {
		if timeIsOver(v.came[at], next.ChangedMonoMs) {
			oldest = at
		}
	}
	v.came = slices.Concat(v.came[:from], v.came[oldest:to], []arrival{next}, v.came[to:])
}

func (v *versions) newest(version uint64) uint64 {
	from, to := v.of(version)
	if from == to {
		return 0
	}
	return v.came[to-1].Id
}

func (v *versions) missedBy(version uint64) []arrival {
	from, to := v.of(version)
	for from < to && v.came[from].Id <= version {
		from++
	}
	return v.came[from:to]
}

func (v *versions) of(version uint64) (from, to int) {
	if !v.Dedicated {
		return 0, len(v.came)
	}
	byApp := func(came arrival, app uint64) int { return cmp.Compare(came.App, app) }
	from, _ = slices.BinarySearchFunc(v.came, version>>32, byApp)
	to, _ = slices.BinarySearchFunc(v.came, version>>32+1, byApp)
	return from, to
}

func timeIsOver(missed arrival, nowMonoMs uint64) bool {
	return arith.SatSubU64(nowMonoMs, missed.ChangedMonoMs) >= missed.MaxAgeMs
}

const lastMs = 10_000

func timeIsNearlyOver(missed arrival, nowMonoMs uint64) bool {
	return arith.SatSubU64(nowMonoMs, missed.ChangedMonoMs) >= missed.MaxAgeMs-min(lastMs, missed.MaxAgeMs/6)
}
