package alarm

import (
	"math"
	"sync/atomic"
	"time"
)

var started = time.Now()

var stopwatch = StopwatchOn(func() int64 { return int64(time.Since(started)) }, machine)

func StopwatchMs() float64 { return stopwatch() }

func TimerMs(leftMs float64) float64 {
	if leftMs > 100 {
		return leftMs * 0.9
	}
	return leftMs
}

type Clocks struct {
	Boottime, Monotonic, Raw func() int64
}

func StopwatchOn(now func() int64, machine Clocks) func() float64 {
	zero, gap := int64(0), int64(math.MaxInt64)
	for range 100 {
		before := machine.Monotonic()
		at := now()
		if apart := machine.Monotonic() - before; apart < gap {
			zero, gap = before-at, apart
		}
		if gap <= steadyNs/10 {
			break
		}
	}
	counter := machine.Raw
	if counter() == 0 {
		counter = now
	}
	var slept atomic.Int64
	slept.Store(math.MinInt64)

	read := func() (ns int64, fake bool) {
		for tries := 1; ; tries++ {
			at := now()
			count, boottime, after := counter(), machine.Boottime(), machine.Monotonic()
			before := at + zero
			if max(after-before, before-after) > fakeNs {
				return at, true
			}
			known := raise(&slept, boottime-after)
			if boottime-before <= known+steadyNs || tries == 10 {
				return count + known, false
			}
		}
	}

	began, _ := read()
	return func() float64 {
		ns, fake := read()
		if !fake {
			ns -= began
		}
		return float64(ns) / 1e6
	}
}

const steadyNs = int64(time.Millisecond)

const fakeNs = int64(10 * 365 * 24 * time.Hour)

func raise(what *atomic.Int64, at int64) int64 {
	for {
		last := what.Load()
		if at <= last {
			return last
		}
		if what.CompareAndSwap(last, at) {
			return at
		}
	}
}

const DriftBound = 2500e-6

func BoottimeMs(stopwatchMs float64) float64 {
	return stopwatchMs + float64(boottimeNs())/1e6 - StopwatchMs()
}
