package machine

import (
	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/arith"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
)

func (s *step) after() {
	s.startNext()
	s.leaveNext()
	s.renewNext()
	s.setDeadlines()
}

func (s *step) setDeadlines() {
	limit, some := s.config.OperationDeadlineMs.Get()
	if !some {
		return
	}
	for _, order := range s.orders {
		if op, asks := question(order).Get(); asks {
			s.setTimer(core.TimerOperationDeadline{Op: op}, limit)
		}
	}
}

func question(order core.Effect) option.Opt[core.OpId] {
	switch order := order.(type) {
	case core.EffectReadOwner:
		return option.Some(order.Op)
	case core.EffectReadNodeLease:
		return option.Some(order.Op)
	case core.EffectRecoverNodeLog:
		return option.Some(order.Op)
	case core.EffectReadCapacityPeers:
		return option.Some(order.Op)
	case core.EffectCasOwner:
		return option.Some(order.Op)
	case core.EffectStartRuntime:
		return option.Some(order.Op)
	case core.EffectPublish:
		return option.Some(order.Op)
	case core.EffectEnsureDurable:
		return option.Some(order.Op)
	case core.EffectReleaseOwner:
		return option.Some(order.Op)
	case core.EffectAdoptReleased:
		return option.Some(order.Op)
	case core.EffectAwaitDurable:
		return option.Some(order.Op)
	case core.EffectFireAlarm:
		return option.Some(order.Op)

	case core.EffectRestore:
	case core.EffectStopRuntime:
	case core.EffectVerifyOwnership:
	case core.EffectReadSelfNodeLease, core.EffectCasNodeLease, core.EffectReadLocalCells:
	case core.EffectEvictionAdmission, core.EffectEvictionFinished, core.EffectScheduleTimer,
		core.EffectReconcileWakeEntry, core.EffectCancelCellActivity, core.EffectStopComes,
		core.EffectAbandonEvictionStop, core.EffectAbortAlarm, core.EffectComplete, core.EffectRelease,
		core.EffectCompleteWorker, core.EffectCloseWebSocket, core.EffectHalt:
	}
	return option.None[core.OpId]()
}

func (s *step) setTimer(timer core.Timer, inMs uint64) {
	s.give(core.EffectScheduleTimer{Timer: timer, AtMonoMs: arith.SatAddU64(s.time.monoMs, inMs)})
}
