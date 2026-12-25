package machine

import (
	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
)

func (m *Machine) moveClocks(event core.Event, wallMs uint64) {
	m.time.stepMs = wallMs
	at := timeOf(event)
	if ms, ok := at.seenMs.Get(); ok {
		m.time.seenMs = max(m.time.seenMs, ms)
	}
	if ms, ok := at.monoMs.Get(); ok {
		m.time.monoMs = max(m.time.monoMs, ms)
	}
}

type eventTime struct {
	seenMs, monoMs option.Opt[uint64]
}

func both(seenMs, monoMs uint64) eventTime {
	return eventTime{seenMs: option.Some(seenMs), monoMs: option.Some(monoMs)}
}
func shared(ms uint64) eventTime    { return eventTime{seenMs: option.Some(ms)} }
func stopwatch(ms uint64) eventTime { return eventTime{monoMs: option.Some(ms)} }

func timeOf(event core.Event) eventTime {
	switch event := event.(type) {
	case core.EventStartNodeLease:
		return both(event.NowMs, event.NowMonoMs)
	case core.EventSelfNodeLeaseRead:
		return both(event.NowMs, event.NowMonoMs)
	case core.EventTimerFired:
		return both(event.NowMs, event.NowMonoMs)
	case core.EventAlarmObserved:
		return both(event.NowMs, event.NowMonoMs)
	case core.EventAlarmFinished:
		return both(event.NowMs, event.NowMonoMs)

	case core.EventOwnerRead:
		return shared(event.NowMs)
	case core.EventNodeLeaseRead:
		return shared(event.NowMs)

	case core.EventNodeLeaseCasCompleted:
		return stopwatch(event.NowMonoMs)
	case core.EventRequestAt:
		return stopwatch(event.NowMonoMs)
	case core.EventCapacityRequestAt:
		return stopwatch(event.NowMonoMs)
	case core.EventHandoffRequestAt:
		return stopwatch(event.NowMonoMs)
	case core.EventWebSocketRequestAt:
		return stopwatch(event.NowMonoMs)
	case core.EventGateRequestAt:
		return stopwatch(event.NowMonoMs)
	case core.EventEvictRequested:
		return stopwatch(event.NowMonoMs)
	case core.EventOutputAt:
		return stopwatch(event.NowMonoMs)
	case core.EventWakeHintAt:
		return stopwatch(event.NowMonoMs)
	case core.EventLoadSampled:
		return stopwatch(event.NowMonoMs)
	case core.EventGenerationChanged:
		return stopwatch(event.NowMonoMs)

	case core.EventLocalCellsRead, core.EventRequest, core.EventWorkerRequest, core.EventBeginPreserve, core.EventCancel,
		core.EventActivityFinished, core.EventOutput, core.EventDurableReached, core.EventOwnershipVerified,
		core.EventWebSocketOpened, core.EventWebSocketClosed, core.EventWakeHint, core.EventNodeLogRecovered,
		core.EventNudgeNodeLease, core.EventCapacityPeersRead, core.EventOwnerCasCompleted, core.EventOwnerReleased,
		core.EventSuccessorAdopted, core.EventRestoreCompleted, core.EventRuntimeStarted, core.EventPublished,
		core.EventDurabilityChecked, core.EventRuntimeStopped, core.EventRuntimeStopFailed,
		core.EventRuntimeStopCancelled, core.EventEvict, core.EventInvalidateRemote, core.EventFleetLeasesSampled,
		core.EventNodeFenced, core.EventReleaseAll, core.EventEngineLost, core.EventRuntimeLost, core.EventSaved,
		core.EventRebalance:
		return eventTime{}
	}
	panic("machine: unknown Event")
}
