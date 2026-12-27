package actor

import (
	"context"
	"log/slog"
	"maps"
	"reflect"
	"slices"
	"strings"

	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/machine"
	"github.com/Cell-Objects/mitosis-go/go/internal/services/wake"
	"github.com/Cell-Objects/mitosis-go/go/internal/trace"
)

func (a *Actor) traceAlarm(event core.Event, effects []core.Effect) {
	var cells []string
	add := func(cell string) {
		for _, seen := range cells {
			if seen == cell {
				return
			}
		}
		cells = append(cells, cell)
	}
	timerCell := ""
	switch e := event.(type) {
	case core.EventAlarmObserved:
		add(e.Cell)
	case core.EventAlarmFinished:
		add(e.Cell)
	case core.EventTimerFired:
		if timer, ok := e.Timer.(core.TimerCellAlarm); ok {
			add(timer.Cell)
			timerCell = timer.Cell
		}
	case core.EventEngineLost:
		for _, cell := range e.Cells {
			add(cell)
		}
	case core.EventStartNodeLease, core.EventRuntimeLost, core.EventSelfNodeLeaseRead, core.EventNodeLeaseCasCompleted,
		core.EventLocalCellsRead, core.EventRequest, core.EventRequestAt, core.EventCapacityRequestAt,
		core.EventHandoffRequestAt, core.EventWebSocketRequestAt, core.EventGateRequestAt, core.EventWorkerRequest,
		core.EventBeginPreserve, core.EventCancel, core.EventActivityFinished, core.EventOutput, core.EventOutputAt,
		core.EventDurableReached, core.EventOwnershipVerified, core.EventWebSocketOpened, core.EventWebSocketClosed,
		core.EventWakeHint, core.EventWakeHintAt, core.EventOwnerRead, core.EventNodeLogRecovered,
		core.EventNudgeNodeLease, core.EventNodeLeaseRead, core.EventCapacityPeersRead, core.EventOwnerCasCompleted,
		core.EventOwnerReleased, core.EventSuccessorAdopted, core.EventRestoreCompleted, core.EventRuntimeStarted,
		core.EventGenerationChanged, core.EventPublished, core.EventDurabilityChecked, core.EventRuntimeStopped,
		core.EventRuntimeStopFailed, core.EventRuntimeStopCancelled, core.EventEvict, core.EventEvictRequested,
		core.EventLoadSampled, core.EventInvalidateRemote, core.EventFleetLeasesSampled, core.EventNodeFenced,
		core.EventReleaseAll, core.EventRebalance,
		core.EventSaved:
	}
	if dropsMirrors(event, effects) {
		for _, cell := range slices.Sorted(maps.Keys(a.alarmShown)) {
			if _, ok := a.state.AlarmOf(cell); !ok {
				add(cell)
			}
		}
	}
	for _, effect := range effects {
		switch e := effect.(type) {
		case core.EffectFireAlarm:
			add(e.Cell)
		case core.EffectAbortAlarm:
			add(e.Cell)
		case core.EffectReconcileWakeEntry:
			add(e.Cell)
		case core.EffectCancelCellActivity:
			if e.Alarm.IsSome() {
				add(e.Cell)
			}
		case core.EffectScheduleTimer:
			if timer, ok := e.Timer.(core.TimerCellAlarm); ok {
				add(timer.Cell)
			}
		case core.EffectEvictionAdmission, core.EffectEvictionFinished, core.EffectReadSelfNodeLease,
			core.EffectCasNodeLease, core.EffectReadLocalCells, core.EffectReadOwner, core.EffectReadNodeLease,
			core.EffectRecoverNodeLog, core.EffectReadCapacityPeers, core.EffectCasOwner, core.EffectReleaseOwner,
			core.EffectAdoptReleased, core.EffectRestore, core.EffectStartRuntime, core.EffectPublish,
			core.EffectEnsureDurable, core.EffectAwaitDurable, core.EffectVerifyOwnership, core.EffectStopRuntime,
			core.EffectAbandonEvictionStop, core.EffectComplete, core.EffectRelease, core.EffectCompleteWorker,
			core.EffectCloseWebSocket, core.EffectStopComes, core.EffectHalt:
		}
	}
	if len(cells) == 0 {
		return
	}
	trigger := reflect.TypeOf(event).Name()
	if a.alarmShown == nil {
		a.alarmShown = map[string]bool{}
	}
	for _, cell := range cells {
		if traceAlarmState(a.state, cell, trigger, cell == timerCell, effects) {
			a.alarmShown[cell] = true
		} else {
			delete(a.alarmShown, cell)
		}
	}
}

func dropsMirrors(event core.Event, effects []core.Effect) bool {
	_, engineLost := event.(core.EventEngineLost)
	_, runtimeLost := event.(core.EventRuntimeLost)
	_, stopped := event.(core.EventRuntimeStopped)
	started, isStart := event.(core.EventRuntimeStarted)
	published, isPublish := event.(core.EventPublished)
	failed := isStart && started.Result.IsErr() || isPublish && published.Result.IsErr()
	if engineLost || runtimeLost || stopped || failed {
		return true
	}
	for _, effect := range effects {
		if _, halt := effect.(core.EffectHalt); halt {
			return true
		}
	}
	return false
}

func traceAlarmState(state *machine.Machine, cell, trigger string, timerFired bool, effects []core.Effect) bool {
	attrs := []slog.Attr{trace.Cell(cell), slog.String("trigger", trigger)}
	view, ok := state.AlarmOf(cell)
	switch {
	case !ok:
		attrs = append(attrs, slog.String("state", "none"))
	case view.Firing:
		attrs = append(attrs, slog.String("state", "firing"), trace.Op(view.Op))
	default:
		attrs = append(attrs, slog.String("state", "armed"))
	}
	if ok {
		attrs = append(attrs, slog.Int64("at_ms", view.AtMs), slog.Uint64("version_epoch", view.SourceEpoch),
			slog.Uint64("version_seq", view.SourceSequence), slog.Bool("covered", view.Covered),
			slog.Uint64("timer_gen", view.Generation))
	}
	phase := "none"
	if p, known := state.Phase(cell); known {
		phase = strings.TrimPrefix(reflect.TypeOf(p).Name(), "Phase")
	}
	attrs = append(attrs, slog.Bool("draining", state.Draining()), slog.String("phase", phase))
	fired, rearmed := false, false
	for _, effect := range effects {
		switch e := effect.(type) {
		case core.EffectFireAlarm:
			if e.Cell == cell {
				fired = true
			}
		case core.EffectScheduleTimer:
			if timer, isAlarm := e.Timer.(core.TimerCellAlarm); isAlarm && timer.Cell == cell {
				rearmed = true
				attrs = append(attrs, slog.Uint64("timer_at_mono_ms", e.AtMonoMs))
			}
		case core.EffectEvictionAdmission, core.EffectEvictionFinished, core.EffectReadSelfNodeLease,
			core.EffectCasNodeLease, core.EffectReadLocalCells, core.EffectReadOwner, core.EffectReadNodeLease,
			core.EffectRecoverNodeLog, core.EffectReadCapacityPeers, core.EffectCasOwner, core.EffectReconcileWakeEntry,
			core.EffectReleaseOwner, core.EffectAdoptReleased, core.EffectCancelCellActivity, core.EffectRestore,
			core.EffectStartRuntime, core.EffectPublish, core.EffectEnsureDurable, core.EffectAwaitDurable,
			core.EffectVerifyOwnership, core.EffectStopRuntime, core.EffectAbandonEvictionStop, core.EffectAbortAlarm,
			core.EffectComplete, core.EffectRelease, core.EffectCompleteWorker, core.EffectCloseWebSocket,
			core.EffectStopComes, core.EffectHalt:
		}
	}
	switch {
	case fired:
		attrs = append(attrs, slog.String("decided", "fire"))
	case timerFired && rearmed && state.Draining() && (phase == "Resident" || phase == "EnsuringDurability"):
		attrs = append(attrs, slog.String("decided", "defer"))
	case timerFired && rearmed:
		attrs = append(attrs, slog.String("decided", "rearm"))
	}
	trace.Alarm.Event(context.Background(), "alarm.state", attrs...)
	return ok
}

func versionAttrs(alarm wake.AlarmSnapshot) []slog.Attr {
	attrs := make([]slog.Attr, 0, 3)
	if at, ok := alarm.AtMs(); ok {
		attrs = append(attrs, slog.Int64("at_ms", at))
	} else {
		attrs = append(attrs, slog.String("at_ms", "none"))
	}
	if source, ok := alarm.Source(); ok {
		attrs = append(attrs, slog.Uint64("version_epoch", source.ID.Epoch), slog.Uint64("version_seq", source.ID.Sequence))
	}
	return attrs
}
