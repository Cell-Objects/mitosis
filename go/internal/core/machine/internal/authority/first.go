package authority

import (
	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/arith"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
	"github.com/Cell-Objects/mitosis-go/go/internal/logtier"
)

func (l *Lease) Start(event core.EventStartNodeLease, now Clocks, numbers Numbers) []Step {
	switch l.stage.(type) {
	case notStarted:
		return l.begin(event.Spec, event.NowMs, false, now, numbers)
	case reading, writing, held, waiting, fenced:
	}
	return nil
}

func (l *Lease) begin(spec core.NodeLeaseSpec, wallMs uint64, nudged bool, now Clocks, numbers Numbers) []Step {
	record := core.NodeLeaseRecord{
		Node: l.node, Addr: spec.Addr, PeerProtocol: spec.PeerProtocol, Generation: spec.Generation,
		ExpiresMs: arith.SatAddU64(wallMs, spec.TtlMs),
	}
	op := numbers.Op()
	l.stage = reading{op: op, try: attempt{
		record: record, beganMonoMs: now.MonoMs, basis: first{spec: spec}, nudged: nudged,
	}}
	return []Step{Read{Op: op}}
}

func (l *Lease) tryLater(spec core.NodeLeaseSpec, nudged bool, now Clocks, numbers Numbers) []Step {
	timer := numbers.Timer()
	l.stage = waiting{spec: spec, timer: timer, nudged: nudged}
	return []Step{SetRenewTimer{Timer: timer, AtMonoMs: arith.SatAddU64(now.MonoMs, renewEvery(spec))}}
}

func (l *Lease) firstRead(
	stage reading, basis first, found option.Opt[core.NodeLeaseRecord], at, now Clocks, numbers Numbers,
) []Step {
	record, exists := found.Get()
	switch {
	case exists && sameRecord(record, stage.try.record):
		return l.landed(stage.try, record, at.MonoMs, now, numbers)
	case stage.unsure:
		return l.tryLater(basis.spec, stage.try.nudged, now, numbers)
	case !exists:
		return l.write(stage.try, core.CasGuardAbsent{}, numbers)
	case !mayReplace(record, basis.spec, at.WallMs):
		return l.tryLater(basis.spec, stage.try.nudged, now, numbers)
	}
	basis.resume = record.ExpiresMs > at.WallMs && arith.MaybeEqual(basis.spec.ResumeGeneration, option.Some(record.Generation))
	basis.before = option.Some(Clocks{
		WallMs: record.ExpiresMs, MonoMs: arith.SatAddU64(at.MonoMs, arith.SatSubU64(record.ExpiresMs, at.WallMs)),
	})
	stage.try.basis = basis
	return l.write(stage.try, core.CasGuardMatch{Etag: record.Etag}, numbers)
}

func (f first) goesOn(landed Clocks) bool {
	before, known := f.before.Get()
	return f.resume && (!known || landed.before(before))
}

func mayReplace(found core.NodeLeaseRecord, spec core.NodeLeaseSpec, wallMs uint64) bool {
	if core.ForeignLiveLease(found, spec, wallMs) {
		return false
	}
	return found.Generation == spec.Generation || logIsHome(found)
}

func logIsHome(record core.NodeLeaseRecord) bool {
	state, opened := record.LogState.Get()
	return !opened || state == logtier.LogStateSealed
}
