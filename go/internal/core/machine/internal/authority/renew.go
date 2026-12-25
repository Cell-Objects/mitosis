package authority

import (
	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/arith"
)

func renewEvery(spec core.NodeLeaseSpec) uint64 { return max(spec.TtlMs/3, 1) }

func (l *Lease) RenewTimerFired(timer uint64, at, now Clocks, numbers Numbers) []Step {
	switch stage := l.stage.(type) {
	case waiting:
		if timer == stage.timer {
			return l.begin(stage.spec, at.WallMs, stage.nudged, now, numbers)
		}
	case held:
		if timer == stage.grant.timer {
			return l.renew(stage.grant, at, numbers)
		}
	case reading, writing:
		return l.FenceTimerFired(timer, at)
	case notStarted, fenced:
	}
	return nil
}

func (l *Lease) Nudge(event core.EventNudgeNodeLease, numbers Numbers) []Step {
	switch stage := l.stage.(type) {
	case held:
		return l.renew(stage.grant, Clocks{WallMs: event.NowMs, MonoMs: event.NowMonoMs}, numbers)
	case reading:
		stage.try.nudged = true
		l.stage = stage
	case writing:
		stage.try.nudged = true
		l.stage = stage
	case notStarted, waiting, fenced:
	}
	return nil
}

func (l *Lease) renew(current grant, at Clocks, numbers Numbers) []Step {
	if !current.validAt(at) {
		return l.ranOut()
	}
	record := current.record
	record.ExpiresMs = arith.SatAddU64(at.WallMs, current.spec.TtlMs)
	record.Etag = ""
	try := attempt{record: record, beganMonoMs: at.MonoMs, basis: renewal{of: current}}
	return l.write(try, core.CasGuardMatch{Etag: current.record.Etag}, numbers)
}

func (l *Lease) keep(current grant, nudged bool, atMonoMs uint64) []Step {
	l.stage = held{current}
	wait := uint64(1)
	if !nudged {
		wait = current.retryAfter(atMonoMs)
	}
	return []Step{SetRenewTimer{Timer: current.timer, AtMonoMs: arith.SatAddU64(atMonoMs, wait)}}
}

func (g grant) retryAfter(atMonoMs uint64) uint64 {
	left := arith.SatSubU64(g.ends().MonoMs, atMonoMs)
	if usual := renewEvery(g.spec); usual <= left/2 {
		return usual
	}
	return max(left/4, 1)
}

func (l *Lease) renewalRead(stage reading, current grant, record core.NodeLeaseRecord, at, now Clocks, numbers Numbers) []Step {
	switch {
	case sameRecord(record, stage.try.record):
		return l.landed(stage.try, record, at.MonoMs, now, numbers)
	case sameRecord(record, current.record):
		current.record.Etag = record.Etag
		if stage.unsure {
			current = current.withStray(stage.try.record)
		}
		return l.keep(current, stage.try.nudged, at.MonoMs)
	case isStray(record, stage.try.record, current):
		return l.adopt(current, record, at, now)
	}
	return l.lose(core.HaltReasonNodeLeaseMismatch)
}

func isStray(record, tried core.NodeLeaseRecord, current grant) bool {
	if record.ExpiresMs > current.record.ExpiresMs && record.ExpiresMs <= tried.ExpiresMs {
		moved := tried
		moved.ExpiresMs = record.ExpiresMs
		if sameRecord(record, moved) {
			return true
		}
	}
	if record.ExpiresMs < current.record.ExpiresMs {
		return false
	}
	for _, stray := range current.strays {
		if sameRecord(record, stray) {
			return true
		}
	}
	return false
}

func (l *Lease) adopt(current grant, record core.NodeLeaseRecord, at, now Clocks) []Step {
	left := arith.SatSubU64(record.ExpiresMs, at.WallMs)
	if left == 0 || now.WallMs >= current.ends().WallMs {
		return l.ranOut()
	}
	byLease := arith.SatAddU64(current.beganMonoMs, arith.SatSubU64(record.ExpiresMs, current.record.ExpiresMs))
	byNow, ok := arith.CheckedSubU64(arith.SatAddU64(at.MonoMs, left), current.spec.TtlMs)
	if !ok {
		return l.ranOut()
	}
	current.beganMonoMs = min(byLease, byNow)
	current.record = record
	current.strays = nil
	fence := SetFenceTimer{Timer: current.timer, AtMonoMs: current.ends().MonoMs}
	return append([]Step{fence}, l.keep(current, true, at.MonoMs)...)
}
