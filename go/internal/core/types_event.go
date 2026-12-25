package core

import (
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
	"github.com/Cell-Objects/mitosis-go/go/internal/logtier"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/pressure"
	"github.com/Cell-Objects/mitosis-go/go/internal/services/wake"
)

type Event interface {
	isEvent()
	Clone() Event
	Equal(other Event) bool
}

type EventStartNodeLease struct {
	NowMs     uint64
	NowMonoMs uint64
	Spec      NodeLeaseSpec
}

type EventSelfNodeLeaseRead struct {
	Op        OpId
	NowMs     uint64
	NowMonoMs uint64
	Result    option.Result[option.Opt[NodeLeaseRecord], Failure]
}

type EventNodeLeaseCasCompleted struct {
	Op              OpId
	NowMonoMs       uint64
	Result          option.Result[LeaseCasOutcome, Failure]
	StampedLogState option.Opt[logtier.LogState]
}

type EventLocalCellsRead struct {
	Result option.Result[[]LocalCell, Failure]
}

type EventTimerFired struct {
	Timer     Timer
	NowMs     uint64
	NowMonoMs uint64
}

type EventRequest struct {
	Request RequestId
	Cell    CellId
}

type EventRequestAt struct {
	Request   RequestId
	Cell      CellId
	NowMonoMs uint64
}

type EventCapacityRequestAt struct {
	Request   RequestId
	Cell      CellId
	NowMonoMs uint64
}

type EventHandoffRequestAt struct {
	Request   RequestId
	Cell      CellId
	NowMs     uint64
	NowMonoMs uint64
}

type EventWebSocketRequestAt struct {
	Request   RequestId
	Cell      CellId
	Websocket WebSocketId
	NowMs     uint64
	NowMonoMs uint64
}

type EventGateRequestAt struct {
	Request   RequestId
	Cell      CellId
	NowMonoMs uint64
}

type EventWorkerRequest struct {
	Request RequestId
}

type EventBeginPreserve struct{}

type EventCancel struct {
	Request RequestId
}

type EventActivityFinished struct {
	Request RequestId
}

type EventOutput struct {
	Request  RequestId
	Channel  Channel
	Position option.Opt[uint64]
	Observed option.Opt[uint64]
	Epoch    option.Opt[Epoch]
}

type EventOutputAt struct {
	Request   RequestId
	Channel   Channel
	Position  option.Opt[uint64]
	Observed  option.Opt[uint64]
	Epoch     option.Opt[Epoch]
	NowMonoMs uint64
}

type EventDurableReached struct {
	Op     OpId
	Result option.Result[uint64, Failure]
	Source ProofSource
}

type EventOwnershipVerified struct {
	Op     OpId
	Result option.Result[option.Unit, Failure]
}

type EventWebSocketOpened struct {
	Cell      CellId
	Websocket WebSocketId
	Kind      WebSocketKind
}

type EventWebSocketClosed struct {
	Cell      CellId
	Websocket WebSocketId
}

type EventAlarmObserved struct {
	Cell      CellId
	Alarm     wake.AlarmSnapshot
	Covered   bool
	NowMs     uint64
	NowMonoMs uint64
}

type EventAlarmFinished struct {
	Op        OpId
	Cell      CellId
	Epoch     Epoch
	NowMs     uint64
	NowMonoMs uint64
	Result    option.Result[AlarmFinishedOutcome, Failure]
}

type AlarmFinishedOutcome struct {
	Alarm    wake.AlarmSnapshot
	Covered  bool
	Position option.Opt[uint64]
}

type EventWakeHint struct {
	Cell    CellId
	EntryMs int64
	Scope   WakeHintScope
}

type EventWakeHintAt struct {
	Cell      CellId
	EntryMs   int64
	Scope     WakeHintScope
	NowMonoMs uint64
}

type EventOwnerRead struct {
	Op     OpId
	NowMs  uint64
	Result option.Result[option.Opt[OwnerRecord], Failure]
}

type EventNodeLogRecovered struct {
	Op     OpId
	Result option.Result[option.Unit, Failure]
}

type EventNudgeNodeLease struct {
	NowMs     uint64
	NowMonoMs uint64
}

type EventNodeLeaseRead struct {
	Op     OpId
	NowMs  uint64
	Result option.Result[option.Opt[NodeLeaseRecord], Failure]
}

type EventCapacityPeersRead struct {
	Op     OpId
	NowMs  uint64
	Result option.Result[[]CapacityPeer, Failure]
}

type EventOwnerCasCompleted struct {
	Op     OpId
	Result option.Result[CasOutcome, Failure]
}

type EventOwnerReleased struct {
	Op     OpId
	Result option.Result[CasOutcome, Failure]
}

type EventSuccessorAdopted struct {
	Op     OpId
	Result option.Result[AdoptedCell, Failure]
}

type EventRestoreCompleted struct {
	Op     OpId
	Result option.Result[RestoreOutcome, Failure]
}

type EventRuntimeStarted struct {
	Op         OpId
	Isolate    option.Opt[HeapId]
	Generation uint64
	Result     option.Result[option.Unit, Failure]
}

type EventGenerationChanged struct {
	Generation   uint64
	NowMonoMs    uint64
	MaxAgeMs     uint64
	EagerClasses []string
}

type EventPublished struct {
	Op     OpId
	Result option.Result[option.Unit, Failure]
}

type EventDurabilityChecked struct {
	Op     OpId
	Result option.Result[option.Unit, Failure]
}

type EventRuntimeStopped struct {
	Op OpId
}

type EventRuntimeStopFailed struct {
	Op OpId
}

type EventRuntimeStopCancelled struct {
	Op OpId
}

type EventEvict struct {
	Cell CellId
}

type EventEvictRequested struct {
	Request   RequestId
	Cell      CellId
	NowMonoMs uint64
}

type EventLoadSampled struct {
	Load      pressure.Load
	NowMonoMs uint64
}

type EventInvalidateRemote struct {
	Cell  CellId
	Node  NodeId
	Epoch Epoch
}

type EventFleetLeasesSampled struct {
	IssuedMonoMs uint64
	ReceivedMs   uint64
	Peers        []CapacityPeer
}

type EventNodeFenced struct{}

type EventReleaseAll struct{}

type EventEngineLost struct {
	Cells []CellId
}

type EventRuntimeLost struct {
	Op OpId
}

type EventSaved struct {
	Cell     CellId
	Epoch    Epoch
	Position uint64
}

type EventRebalance struct {
	Cells uint
}

func (EventStartNodeLease) isEvent()        {}
func (EventEngineLost) isEvent()            {}
func (EventRuntimeLost) isEvent()           {}
func (EventSaved) isEvent()                 {}
func (EventSelfNodeLeaseRead) isEvent()     {}
func (EventNodeLeaseCasCompleted) isEvent() {}
func (EventLocalCellsRead) isEvent()        {}
func (EventTimerFired) isEvent()            {}
func (EventRequest) isEvent()               {}
func (EventRequestAt) isEvent()             {}
func (EventCapacityRequestAt) isEvent()     {}
func (EventHandoffRequestAt) isEvent()      {}
func (EventWebSocketRequestAt) isEvent()    {}
func (EventGateRequestAt) isEvent()         {}
func (EventWorkerRequest) isEvent()         {}
func (EventBeginPreserve) isEvent()         {}
func (EventCancel) isEvent()                {}
func (EventActivityFinished) isEvent()      {}
func (EventOutput) isEvent()                {}
func (EventOutputAt) isEvent()              {}
func (EventDurableReached) isEvent()        {}
func (EventOwnershipVerified) isEvent()     {}
func (EventWebSocketOpened) isEvent()       {}
func (EventWebSocketClosed) isEvent()       {}
func (EventAlarmObserved) isEvent()         {}
func (EventAlarmFinished) isEvent()         {}
func (EventWakeHint) isEvent()              {}
func (EventWakeHintAt) isEvent()            {}
func (EventOwnerRead) isEvent()             {}
func (EventNodeLogRecovered) isEvent()      {}
func (EventNudgeNodeLease) isEvent()        {}
func (EventNodeLeaseRead) isEvent()         {}
func (EventCapacityPeersRead) isEvent()     {}
func (EventOwnerCasCompleted) isEvent()     {}
func (EventOwnerReleased) isEvent()         {}
func (EventSuccessorAdopted) isEvent()      {}
func (EventRestoreCompleted) isEvent()      {}
func (EventRuntimeStarted) isEvent()        {}
func (EventGenerationChanged) isEvent()     {}
func (EventPublished) isEvent()             {}
func (EventDurabilityChecked) isEvent()     {}
func (EventRuntimeStopped) isEvent()        {}
func (EventRuntimeStopFailed) isEvent()     {}
func (EventRuntimeStopCancelled) isEvent()  {}
func (EventEvict) isEvent()                 {}
func (EventEvictRequested) isEvent()        {}
func (EventLoadSampled) isEvent()           {}
func (EventInvalidateRemote) isEvent()      {}
func (EventFleetLeasesSampled) isEvent()    {}
func (EventNodeFenced) isEvent()            {}
func (EventReleaseAll) isEvent()            {}
func (EventRebalance) isEvent()             {}

func (e EventLocalCellsRead) Clone() Event {
	return EventLocalCellsRead{Result: cloneSliceResult(e.Result)}
}

func (e EventLocalCellsRead) Equal(other Event) bool {
	o, ok := other.(EventLocalCellsRead)
	return ok && equalSliceResult(e.Result, o.Result)
}

func (e EventCapacityPeersRead) Clone() Event {
	return EventCapacityPeersRead{Op: e.Op, NowMs: e.NowMs, Result: cloneSliceResult(e.Result)}
}

func (e EventCapacityPeersRead) Equal(other Event) bool {
	o, ok := other.(EventCapacityPeersRead)
	return ok && e.Op == o.Op && e.NowMs == o.NowMs && equalSliceResult(e.Result, o.Result)
}

func (e EventGenerationChanged) Clone() Event {
	return EventGenerationChanged{
		Generation:   e.Generation,
		NowMonoMs:    e.NowMonoMs,
		MaxAgeMs:     e.MaxAgeMs,
		EagerClasses: cloneSlice(e.EagerClasses),
	}
}

func (e EventGenerationChanged) Equal(other Event) bool {
	o, ok := other.(EventGenerationChanged)
	return ok && e.Generation == o.Generation && e.NowMonoMs == o.NowMonoMs &&
		e.MaxAgeMs == o.MaxAgeMs && equalSlice(e.EagerClasses, o.EagerClasses)
}

func (e EventFleetLeasesSampled) Clone() Event {
	return EventFleetLeasesSampled{
		IssuedMonoMs: e.IssuedMonoMs,
		ReceivedMs:   e.ReceivedMs,
		Peers:        cloneSlice(e.Peers),
	}
}

func (e EventFleetLeasesSampled) Equal(other Event) bool {
	o, ok := other.(EventFleetLeasesSampled)
	return ok && e.IssuedMonoMs == o.IssuedMonoMs && e.ReceivedMs == o.ReceivedMs &&
		equalSlice(e.Peers, o.Peers)
}

func (e EventRuntimeLost) Clone() Event           { return e }
func (e EventRuntimeLost) Equal(other Event) bool { return equalVariant(e, other) }

func (e EventSaved) Clone() Event           { return e }
func (e EventSaved) Equal(other Event) bool { return equalVariant(e, other) }

func (e EventEngineLost) Clone() Event { return EventEngineLost{Cells: cloneSlice(e.Cells)} }
func (e EventEngineLost) Equal(other Event) bool {
	o, ok := other.(EventEngineLost)
	return ok && equalSlice(e.Cells, o.Cells)
}

func cloneSliceResult[T any, E any](r option.Result[[]T, E]) option.Result[[]T, E] {
	if !r.IsOk() {
		return r
	}
	return option.Ok[E](cloneSlice(r.Value))
}

func equalSliceResult[T comparable, E comparable](a, b option.Result[[]T, E]) bool {
	if a.IsOk() != b.IsOk() {
		return false
	}
	if a.IsOk() {
		return equalSlice(a.Value, b.Value)
	}
	return a.Err == b.Err
}

func (e EventStartNodeLease) Clone() Event           { return e }
func (e EventStartNodeLease) Equal(other Event) bool { return equalVariant(e, other) }

func (e EventSelfNodeLeaseRead) Clone() Event           { return e }
func (e EventSelfNodeLeaseRead) Equal(other Event) bool { return equalVariant(e, other) }

func (e EventNodeLeaseCasCompleted) Clone() Event           { return e }
func (e EventNodeLeaseCasCompleted) Equal(other Event) bool { return equalVariant(e, other) }

func (e EventTimerFired) Clone() Event           { return e }
func (e EventTimerFired) Equal(other Event) bool { return equalVariant(e, other) }

func (e EventRequest) Clone() Event           { return e }
func (e EventRequest) Equal(other Event) bool { return equalVariant(e, other) }

func (e EventRequestAt) Clone() Event           { return e }
func (e EventRequestAt) Equal(other Event) bool { return equalVariant(e, other) }

func (e EventCapacityRequestAt) Clone() Event           { return e }
func (e EventCapacityRequestAt) Equal(other Event) bool { return equalVariant(e, other) }

func (e EventHandoffRequestAt) Clone() Event           { return e }
func (e EventHandoffRequestAt) Equal(other Event) bool { return equalVariant(e, other) }

func (e EventWebSocketRequestAt) Clone() Event           { return e }
func (e EventWebSocketRequestAt) Equal(other Event) bool { return equalVariant(e, other) }

func (e EventGateRequestAt) Clone() Event           { return e }
func (e EventGateRequestAt) Equal(other Event) bool { return equalVariant(e, other) }

func (e EventWorkerRequest) Clone() Event           { return e }
func (e EventWorkerRequest) Equal(other Event) bool { return equalVariant(e, other) }

func (e EventBeginPreserve) Clone() Event           { return e }
func (e EventBeginPreserve) Equal(other Event) bool { return equalVariant(e, other) }

func (e EventCancel) Clone() Event           { return e }
func (e EventCancel) Equal(other Event) bool { return equalVariant(e, other) }

func (e EventActivityFinished) Clone() Event           { return e }
func (e EventActivityFinished) Equal(other Event) bool { return equalVariant(e, other) }

func (e EventOutput) Clone() Event           { return e }
func (e EventOutput) Equal(other Event) bool { return equalVariant(e, other) }

func (e EventOutputAt) Clone() Event           { return e }
func (e EventOutputAt) Equal(other Event) bool { return equalVariant(e, other) }

func (e EventDurableReached) Clone() Event           { return e }
func (e EventDurableReached) Equal(other Event) bool { return equalVariant(e, other) }

func (e EventOwnershipVerified) Clone() Event           { return e }
func (e EventOwnershipVerified) Equal(other Event) bool { return equalVariant(e, other) }

func (e EventWebSocketOpened) Clone() Event           { return e }
func (e EventWebSocketOpened) Equal(other Event) bool { return equalVariant(e, other) }

func (e EventWebSocketClosed) Clone() Event           { return e }
func (e EventWebSocketClosed) Equal(other Event) bool { return equalVariant(e, other) }

func (e EventAlarmObserved) Clone() Event           { return e }
func (e EventAlarmObserved) Equal(other Event) bool { return equalVariant(e, other) }

func (e EventAlarmFinished) Clone() Event           { return e }
func (e EventAlarmFinished) Equal(other Event) bool { return equalVariant(e, other) }

func (e EventWakeHint) Clone() Event           { return e }
func (e EventWakeHint) Equal(other Event) bool { return equalVariant(e, other) }

func (e EventWakeHintAt) Clone() Event           { return e }
func (e EventWakeHintAt) Equal(other Event) bool { return equalVariant(e, other) }

func (e EventOwnerRead) Clone() Event           { return e }
func (e EventOwnerRead) Equal(other Event) bool { return equalVariant(e, other) }

func (e EventNodeLogRecovered) Clone() Event           { return e }
func (e EventNodeLogRecovered) Equal(other Event) bool { return equalVariant(e, other) }

func (e EventNudgeNodeLease) Clone() Event           { return e }
func (e EventNudgeNodeLease) Equal(other Event) bool { return equalVariant(e, other) }

func (e EventNodeLeaseRead) Clone() Event           { return e }
func (e EventNodeLeaseRead) Equal(other Event) bool { return equalVariant(e, other) }

func (e EventOwnerCasCompleted) Clone() Event           { return e }
func (e EventOwnerCasCompleted) Equal(other Event) bool { return equalVariant(e, other) }

func (e EventOwnerReleased) Clone() Event           { return e }
func (e EventOwnerReleased) Equal(other Event) bool { return equalVariant(e, other) }

func (e EventSuccessorAdopted) Clone() Event           { return e }
func (e EventSuccessorAdopted) Equal(other Event) bool { return equalVariant(e, other) }

func (e EventRestoreCompleted) Clone() Event           { return e }
func (e EventRestoreCompleted) Equal(other Event) bool { return equalVariant(e, other) }

func (e EventRuntimeStarted) Clone() Event           { return e }
func (e EventRuntimeStarted) Equal(other Event) bool { return equalVariant(e, other) }

func (e EventPublished) Clone() Event           { return e }
func (e EventPublished) Equal(other Event) bool { return equalVariant(e, other) }

func (e EventDurabilityChecked) Clone() Event           { return e }
func (e EventDurabilityChecked) Equal(other Event) bool { return equalVariant(e, other) }

func (e EventRuntimeStopped) Clone() Event           { return e }
func (e EventRuntimeStopped) Equal(other Event) bool { return equalVariant(e, other) }

func (e EventRuntimeStopFailed) Clone() Event           { return e }
func (e EventRuntimeStopFailed) Equal(other Event) bool { return equalVariant(e, other) }

func (e EventRuntimeStopCancelled) Clone() Event           { return e }
func (e EventRuntimeStopCancelled) Equal(other Event) bool { return equalVariant(e, other) }

func (e EventEvict) Clone() Event           { return e }
func (e EventEvict) Equal(other Event) bool { return equalVariant(e, other) }

func (e EventEvictRequested) Clone() Event           { return e }
func (e EventEvictRequested) Equal(other Event) bool { return equalVariant(e, other) }

func (e EventLoadSampled) Clone() Event           { return e }
func (e EventLoadSampled) Equal(other Event) bool { return equalVariant(e, other) }

func (e EventInvalidateRemote) Clone() Event           { return e }
func (e EventInvalidateRemote) Equal(other Event) bool { return equalVariant(e, other) }

func (e EventNodeFenced) Clone() Event           { return e }
func (e EventNodeFenced) Equal(other Event) bool { return equalVariant(e, other) }

func (e EventReleaseAll) Clone() Event           { return e }
func (e EventReleaseAll) Equal(other Event) bool { return equalVariant(e, other) }

func (e EventRebalance) Clone() Event           { return e }
func (e EventRebalance) Equal(other Event) bool { return equalVariant(e, other) }
