package authority

import (
	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/arith"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
)

func (l *Lease) ReadAnswered(event core.EventSelfNodeLeaseRead, now Clocks, numbers Numbers) []Step {
	switch stage := l.stage.(type) {
	case reading:
		if stage.op == event.Op {
			return l.read(stage, event, now, numbers)
		}
	case notStarted, writing, held, waiting, fenced:
	}
	return nil
}

func (l *Lease) read(stage reading, event core.EventSelfNodeLeaseRead, now Clocks, numbers Numbers) []Step {
	at := Clocks{WallMs: event.NowMs, MonoMs: event.NowMonoMs}
	found, answered := event.Result.Get()
	if !answered {
		return l.failed(stage.try, stage.unsure, at.MonoMs, now, numbers)
	}
	switch basis := stage.try.basis.(type) {
	case first:
		return l.firstRead(stage, basis, found, at, now, numbers)
	case renewal:
		if record, exists := found.Get(); exists {
			return l.renewalRead(stage, basis.of, record, at, now, numbers)
		}
	}
	return l.lose(core.HaltReasonNodeLeaseMissing)
}

func (l *Lease) WriteAnswered(event core.EventNodeLeaseCasCompleted, now Clocks, numbers Numbers) []Step {
	switch stage := l.stage.(type) {
	case writing:
		if stage.op == event.Op {
			return l.written(stage.try, event, now, numbers)
		}
	case notStarted, reading, held, waiting, fenced:
	}
	return nil
}

func (l *Lease) written(try attempt, event core.EventNodeLeaseCasCompleted, now Clocks, numbers Numbers) []Step {
	outcome, answered := event.Result.Get()
	if !answered && event.Result.Err == core.FailureDefinite {
		return l.failed(try, false, event.NowMonoMs, now, numbers)
	}
	try.record.LogState = event.StampedLogState
	if answered {
		switch outcome := outcome.(type) {
		case core.LeaseCasOutcomeApplied:
			record := try.record
			record.Etag = outcome.Etag
			return l.landed(try, record, event.NowMonoMs, now, numbers)
		case core.LeaseCasOutcomeRejected:
		}
	}
	op := numbers.Op()
	l.stage = reading{op: op, try: try, unsure: !answered}
	return []Step{Read{Op: op, HeldUntilMs: try.heldUntilMs()}}
}

func (l *Lease) write(try attempt, guard core.CasGuard, numbers Numbers) []Step {
	op := numbers.Op()
	l.stage = writing{op: op, try: try}
	return []Step{Write{Op: op, Guard: guard, Record: try.record, HeldUntilMs: try.heldUntilMs()}}
}

func (a attempt) heldUntilMs() option.Opt[uint64] {
	if current, ok := a.renews(); ok {
		return option.Some(current.ends().WallMs)
	}
	return option.None[uint64]()
}

func (l *Lease) failed(try attempt, unsure bool, atMonoMs uint64, now Clocks, numbers Numbers) []Step {
	switch basis := try.basis.(type) {
	case first:
		return l.tryLater(basis.spec, try.nudged, now, numbers)
	case renewal:
		if unsure {
			basis.of = basis.of.withStray(try.record)
		}
		return l.keep(basis.of, try.nudged, atMonoMs)
	}
	return nil
}

func (l *Lease) landed(try attempt, record core.NodeLeaseRecord, atMonoMs uint64, now Clocks, numbers Numbers) []Step {
	next := grant{record: record, beganMonoMs: try.beganMonoMs}
	var follows []Step
	switch basis := try.basis.(type) {
	case first:
		next.spec = basis.spec
		if atMonoMs >= next.ends().MonoMs {
			return l.tryLater(basis.spec, try.nudged, now, numbers)
		}
		next.rooms, follows = ReadToConfirm, []Step{BecameOwner{}}
		if basis.goesOn(Clocks{WallMs: now.WallMs, MonoMs: atMonoMs}) {
			next.rooms, follows = ReadToResume, []Step{ResumedRooms{}}
			if l.ending {
				next.rooms = NoLocalRead
			}
		}
	case renewal:
		next.spec, next.rooms = basis.of.spec, basis.of.rooms
		if atMonoMs >= next.ends().MonoMs || !basis.of.validAt(Clocks{WallMs: now.WallMs, MonoMs: atMonoMs}) {
			return l.ranOut()
		}
	}
	next.timer = numbers.Timer()
	l.stage = held{next}
	wait := renewEvery(next.spec)
	if try.nudged {
		wait = 1
	}
	return append([]Step{
		SetRenewTimer{Timer: next.timer, AtMonoMs: arith.SatAddU64(next.beganMonoMs, wait)},
		SetFenceTimer{Timer: next.timer, AtMonoMs: next.ends().MonoMs},
	}, follows...)
}

func sameRecord(a, b core.NodeLeaseRecord) bool {
	a.Etag, b.Etag = "", ""
	return a == b
}
