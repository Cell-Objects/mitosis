package machine

import (
	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/machine/internal/authority"
)

func (s *step) mayAct() bool { return s.lease.MayAct(s.now(), s.config.RequireNodeLease) }

func (s *step) now() authority.Clocks {
	return authority.Clocks{WallMs: s.time.stepMs, MonoMs: s.time.monoMs}
}

func (s *step) followLease(steps []authority.Step) {
	for _, next := range steps {
		switch next := next.(type) {
		case authority.Read:
			s.give(core.EffectReadSelfNodeLease{Op: next.Op, AuthorityExpiresMs: next.HeldUntilMs})
		case authority.Write:
			s.give(core.EffectCasNodeLease{
				Op: next.Op, Guard: next.Guard, Record: next.Record, AuthorityExpiresMs: next.HeldUntilMs,
			})
		case authority.SetRenewTimer:
			s.give(core.EffectScheduleTimer{
				Timer: core.TimerNodeLeaseRenew{Generation: next.Timer}, AtMonoMs: next.AtMonoMs,
			})
		case authority.SetFenceTimer:
			s.give(core.EffectScheduleTimer{
				Timer: core.TimerNodeLeaseFence{Generation: next.Timer}, AtMonoMs: next.AtMonoMs,
			})
		case authority.BecameOwner, authority.ResumedRooms:
			s.give(core.EffectReadLocalCells{})
		case authority.Lost:
			s.loseRooms()
		case authority.Halt:
			s.halt = append(s.halt, core.EffectHalt{Code: haltCode, Reason: next.Reason})
		}
	}
}

const haltCode = 3
