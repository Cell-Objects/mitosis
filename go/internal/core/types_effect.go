package core

import (
	"cmp"
	"strings"

	"github.com/Cell-Objects/mitosis-go/go/internal/core/coretypes"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
	"github.com/Cell-Objects/mitosis-go/go/internal/services/wake"
)

type Route interface {
	isRoute()
}

type RouteLocal struct{}

type RouteRemote struct {
	Node         NodeId
	Addr         string
	Epoch        Epoch
	PeerProtocol uint16
}

func (RouteLocal) isRoute()  {}
func (RouteRemote) isRoute() {}

type WorkerRoute struct {
	Cell  CellId
	Epoch Epoch
}

type RequestError uint8

const (
	RequestErrorNodeUnavailable RequestError = iota
	RequestErrorResolveFailed
	RequestErrorAcquireFailed
	RequestErrorRestoreFailed
	RequestErrorRuntimeFailed
	RequestErrorPublishFailed
	RequestErrorNodeFenced
	RequestErrorPeerIncompatible
	RequestErrorCapacityExhausted
	RequestErrorDurabilityUnproven
)

func (e RequestError) String() string {
	switch e {
	case RequestErrorNodeUnavailable:
		return "NodeUnavailable"
	case RequestErrorResolveFailed:
		return "ResolveFailed"
	case RequestErrorAcquireFailed:
		return "AcquireFailed"
	case RequestErrorRestoreFailed:
		return "RestoreFailed"
	case RequestErrorRuntimeFailed:
		return "RuntimeFailed"
	case RequestErrorPublishFailed:
		return "PublishFailed"
	case RequestErrorNodeFenced:
		return "NodeFenced"
	case RequestErrorPeerIncompatible:
		return "PeerIncompatible"
	case RequestErrorCapacityExhausted:
		return "CapacityExhausted"
	case RequestErrorDurabilityUnproven:
		return "DurabilityUnproven"
	}
	return coretypes.UnknownVariant("RequestError", uint8(e))
}

type EvictSuccess uint8

const (
	EvictSuccessEvicted EvictSuccess = iota
	EvictSuccessAlreadyAbsent
)

func (s EvictSuccess) String() string {
	switch s {
	case EvictSuccessEvicted:
		return "Evicted"
	case EvictSuccessAlreadyAbsent:
		return "AlreadyAbsent"
	}
	return coretypes.UnknownVariant("EvictSuccess", uint8(s))
}

type EvictRefusal uint8

const (
	EvictRefusalNodeUnavailable EvictRefusal = iota
	EvictRefusalCellActive
	EvictRefusalCellTransitioning
	EvictRefusalAlarmImminent
	EvictRefusalAlarmUncovered
	EvictRefusalConcurrencyLimit
)

func (r EvictRefusal) String() string {
	switch r {
	case EvictRefusalNodeUnavailable:
		return "NodeUnavailable"
	case EvictRefusalCellActive:
		return "CellActive"
	case EvictRefusalCellTransitioning:
		return "CellTransitioning"
	case EvictRefusalAlarmImminent:
		return "AlarmImminent"
	case EvictRefusalAlarmUncovered:
		return "AlarmUncovered"
	case EvictRefusalConcurrencyLimit:
		return "ConcurrencyLimit"
	}
	return coretypes.UnknownVariant("EvictRefusal", uint8(r))
}

type EvictCancellation uint8

const (
	EvictCancellationActivity EvictCancellation = iota
	EvictCancellationAlarm
	EvictCancellationNodeFenced
)

func (c EvictCancellation) String() string {
	switch c {
	case EvictCancellationActivity:
		return "Activity"
	case EvictCancellationAlarm:
		return "Alarm"
	case EvictCancellationNodeFenced:
		return "NodeFenced"
	}
	return coretypes.UnknownVariant("EvictCancellation", uint8(c))
}

type EvictFailure uint8

const (
	EvictFailureDurability EvictFailure = iota
	EvictFailureDurabilityTimeout
	EvictFailureRuntimeStop
	EvictFailureActorUnavailable
	EvictFailureReplyLost
)

func (f EvictFailure) String() string {
	switch f {
	case EvictFailureDurability:
		return "Durability"
	case EvictFailureDurabilityTimeout:
		return "DurabilityTimeout"
	case EvictFailureRuntimeStop:
		return "RuntimeStop"
	case EvictFailureActorUnavailable:
		return "ActorUnavailable"
	case EvictFailureReplyLost:
		return "ReplyLost"
	}
	return coretypes.UnknownVariant("EvictFailure", uint8(f))
}

type EvictError interface {
	isEvictError()
	Kind() string
	Reason() string
	String() string
	Error() string
}

type EvictErrorRefused struct {
	Refusal EvictRefusal
}

type EvictErrorCancelled struct {
	Cancellation EvictCancellation
}

type EvictErrorFailed struct {
	Failure EvictFailure
}

func (EvictErrorRefused) isEvictError()   {}
func (EvictErrorCancelled) isEvictError() {}
func (EvictErrorFailed) isEvictError()    {}

func (EvictErrorRefused) Kind() string   { return "refused" }
func (EvictErrorCancelled) Kind() string { return "cancelled" }
func (EvictErrorFailed) Kind() string    { return "failed" }

func (e EvictErrorRefused) Reason() string {
	switch e.Refusal {
	case EvictRefusalNodeUnavailable:
		return "node_unavailable"
	case EvictRefusalCellActive:
		return "cell_active"
	case EvictRefusalCellTransitioning:
		return "cell_transitioning"
	case EvictRefusalAlarmImminent:
		return "alarm_imminent"
	case EvictRefusalAlarmUncovered:
		return "alarm_uncovered"
	case EvictRefusalConcurrencyLimit:
		return "eviction_limit"
	}
	return coretypes.UnknownVariant("EvictRefusal", uint8(e.Refusal))
}

func (e EvictErrorCancelled) Reason() string {
	switch e.Cancellation {
	case EvictCancellationActivity:
		return "new_activity"
	case EvictCancellationAlarm:
		return "alarm_activity"
	case EvictCancellationNodeFenced:
		return "node_fenced"
	}
	return coretypes.UnknownVariant("EvictCancellation", uint8(e.Cancellation))
}

func (e EvictErrorFailed) Reason() string {
	switch e.Failure {
	case EvictFailureDurability:
		return "durability_failed"
	case EvictFailureDurabilityTimeout:
		return "durability_timeout"
	case EvictFailureRuntimeStop:
		return "runtime_stop_failed"
	case EvictFailureActorUnavailable:
		return "actor_unavailable"
	case EvictFailureReplyLost:
		return "reply_lost"
	}
	return coretypes.UnknownVariant("EvictFailure", uint8(e.Failure))
}

func (e EvictErrorRefused) String() string   { return e.Kind() + ": " + e.Reason() }
func (e EvictErrorCancelled) String() string { return e.Kind() + ": " + e.Reason() }
func (e EvictErrorFailed) String() string    { return e.Kind() + ": " + e.Reason() }

func (e EvictErrorRefused) Error() string   { return e.String() }
func (e EvictErrorCancelled) Error() string { return e.String() }
func (e EvictErrorFailed) Error() string    { return e.String() }

type EvictionAdmission uint8

const (
	EvictionAdmissionAbsent EvictionAdmission = iota
	EvictionAdmissionPending
)

func (a EvictionAdmission) String() string {
	switch a {
	case EvictionAdmissionAbsent:
		return "Absent"
	case EvictionAdmissionPending:
		return "Pending"
	}
	return coretypes.UnknownVariant("EvictionAdmission", uint8(a))
}

type Effect interface {
	isEffect()
	Clone() Effect
	Equal(other Effect) bool
}

type EffectEvictionAdmission struct {
	Request RequestId
	Result  option.Result[EvictionAdmission, EvictError]
}

type EffectEvictionFinished struct {
	Request RequestId
	Result  option.Result[EvictSuccess, EvictError]
}

type EffectScheduleTimer struct {
	Timer    Timer
	AtMonoMs uint64
}

type EffectReadSelfNodeLease struct {
	Op                 OpId
	AuthorityExpiresMs option.Opt[uint64]
}

type EffectCasNodeLease struct {
	Op                 OpId
	Guard              CasGuard
	Record             NodeLeaseRecord
	AuthorityExpiresMs option.Opt[uint64]
}

type EffectReadLocalCells struct{}

type EffectReadOwner struct {
	Op   OpId
	Cell CellId
}

type EffectReadNodeLease struct {
	Op    OpId
	Cell  CellId
	Owner NodeId
}

type EffectRecoverNodeLog struct {
	Op    OpId
	Cell  CellId
	Owner NodeId
}

type EffectReadCapacityPeers struct {
	Op   OpId
	Cell CellId
}

type EffectCasOwner struct {
	Op       OpId
	Cell     CellId
	Guard    CasGuard
	Epoch    Epoch
	Takeover bool
}

type EffectReconcileWakeEntry struct {
	Cell  CellId
	Alarm wake.AlarmSnapshot
}

type EffectReleaseOwner struct {
	Op    OpId
	Cell  CellId
	Epoch Epoch
}

type EffectAdoptReleased struct {
	Op            OpId
	Cell          CellId
	ReleasedEpoch Epoch
	Rebalance     bool
}

type EffectCancelCellActivity struct {
	Cell             CellId
	Requests         []RequestId
	Websockets       []WebSocketId
	Alarm            option.Opt[OpId]
	KeepHibernatable bool
	GoingAway        bool `stepcodec:"omitzero"`
}

type EffectStopComes struct{ Cell CellId }

type EffectRestore struct {
	Op   OpId
	Cell CellId
	Spec RestoreSpec
}

type EffectStartRuntime struct {
	Op    OpId
	Cell  CellId
	Epoch Epoch
}

type EffectPublish struct {
	Op    OpId
	Cell  CellId
	Epoch Epoch
}

type EffectEnsureDurable struct {
	Op        OpId
	Cell      CellId
	Epoch     Epoch
	Revocable bool
}

type EffectAwaitDurable struct {
	Op       OpId
	Cell     CellId
	Epoch    Epoch
	Position uint64
}

type EffectVerifyOwnership struct {
	Op    OpId
	Cell  CellId
	Epoch Epoch
}

type EffectStopRuntime struct {
	Op      OpId
	Cell    CellId
	Epoch   Epoch
	Cause   StopCause
	Bounded bool
}

type EffectAbandonEvictionStop struct {
	Op   OpId
	Cell CellId
}

type EffectFireAlarm struct {
	Op          OpId
	Cell        CellId
	Epoch       Epoch
	ScheduledMs int64
}

type EffectAbortAlarm struct {
	Op   OpId
	Cell CellId
}

type EffectComplete struct {
	Request RequestId
	Result  option.Result[Route, RequestError]
}

type EffectRelease struct {
	Request RequestId
	Channel Channel
	Result  option.Result[option.Unit, RequestError]
}

type EffectCompleteWorker struct {
	Request RequestId
	Route   option.Opt[WorkerRoute]
}

type EffectCloseWebSocket struct {
	Cell      CellId
	Websocket WebSocketId
}

type EffectHalt struct {
	Code   int32
	Reason HaltReason
}

func (EffectEvictionAdmission) isEffect()   {}
func (EffectEvictionFinished) isEffect()    {}
func (EffectScheduleTimer) isEffect()       {}
func (EffectReadSelfNodeLease) isEffect()   {}
func (EffectCasNodeLease) isEffect()        {}
func (EffectReadLocalCells) isEffect()      {}
func (EffectReadOwner) isEffect()           {}
func (EffectReadNodeLease) isEffect()       {}
func (EffectRecoverNodeLog) isEffect()      {}
func (EffectReadCapacityPeers) isEffect()   {}
func (EffectCasOwner) isEffect()            {}
func (EffectReconcileWakeEntry) isEffect()  {}
func (EffectReleaseOwner) isEffect()        {}
func (EffectAdoptReleased) isEffect()       {}
func (EffectCancelCellActivity) isEffect()  {}
func (EffectStopComes) isEffect()           {}
func (EffectRestore) isEffect()             {}
func (EffectStartRuntime) isEffect()        {}
func (EffectPublish) isEffect()             {}
func (EffectEnsureDurable) isEffect()       {}
func (EffectAwaitDurable) isEffect()        {}
func (EffectVerifyOwnership) isEffect()     {}
func (EffectStopRuntime) isEffect()         {}
func (EffectAbandonEvictionStop) isEffect() {}
func (EffectFireAlarm) isEffect()           {}
func (EffectAbortAlarm) isEffect()          {}
func (EffectComplete) isEffect()            {}
func (EffectRelease) isEffect()             {}
func (EffectCompleteWorker) isEffect()      {}
func (EffectCloseWebSocket) isEffect()      {}
func (EffectHalt) isEffect()                {}

func (e EffectCancelCellActivity) Clone() Effect {
	return EffectCancelCellActivity{
		Cell:             e.Cell,
		Requests:         cloneSlice(e.Requests),
		Websockets:       cloneSlice(e.Websockets),
		Alarm:            e.Alarm,
		KeepHibernatable: e.KeepHibernatable,
		GoingAway:        e.GoingAway,
	}
}

func (e EffectCancelCellActivity) Equal(other Effect) bool {
	o, ok := other.(EffectCancelCellActivity)
	return ok && e.Cell == o.Cell && equalSlice(e.Requests, o.Requests) &&
		equalSlice(e.Websockets, o.Websockets) && e.Alarm == o.Alarm &&
		e.KeepHibernatable == o.KeepHibernatable && e.GoingAway == o.GoingAway
}

func (e EffectEvictionAdmission) Clone() Effect           { return e }
func (e EffectEvictionAdmission) Equal(other Effect) bool { return equalVariant(e, other) }

func (e EffectEvictionFinished) Clone() Effect           { return e }
func (e EffectEvictionFinished) Equal(other Effect) bool { return equalVariant(e, other) }

func (e EffectScheduleTimer) Clone() Effect           { return e }
func (e EffectScheduleTimer) Equal(other Effect) bool { return equalVariant(e, other) }

func (e EffectReadSelfNodeLease) Clone() Effect           { return e }
func (e EffectReadSelfNodeLease) Equal(other Effect) bool { return equalVariant(e, other) }

func (e EffectCasNodeLease) Clone() Effect           { return e }
func (e EffectCasNodeLease) Equal(other Effect) bool { return equalVariant(e, other) }

func (e EffectReadLocalCells) Clone() Effect           { return e }
func (e EffectReadLocalCells) Equal(other Effect) bool { return equalVariant(e, other) }

func (e EffectReadOwner) Clone() Effect           { return e }
func (e EffectReadOwner) Equal(other Effect) bool { return equalVariant(e, other) }

func (e EffectReadNodeLease) Clone() Effect           { return e }
func (e EffectReadNodeLease) Equal(other Effect) bool { return equalVariant(e, other) }

func (e EffectRecoverNodeLog) Clone() Effect           { return e }
func (e EffectRecoverNodeLog) Equal(other Effect) bool { return equalVariant(e, other) }

func (e EffectReadCapacityPeers) Clone() Effect           { return e }
func (e EffectReadCapacityPeers) Equal(other Effect) bool { return equalVariant(e, other) }

func (e EffectCasOwner) Clone() Effect           { return e }
func (e EffectCasOwner) Equal(other Effect) bool { return equalVariant(e, other) }

func (e EffectReconcileWakeEntry) Clone() Effect           { return e }
func (e EffectReconcileWakeEntry) Equal(other Effect) bool { return equalVariant(e, other) }

func (e EffectReleaseOwner) Clone() Effect           { return e }
func (e EffectReleaseOwner) Equal(other Effect) bool { return equalVariant(e, other) }

func (e EffectAdoptReleased) Clone() Effect           { return e }
func (e EffectAdoptReleased) Equal(other Effect) bool { return equalVariant(e, other) }

func (e EffectStopComes) Clone() Effect           { return e }
func (e EffectStopComes) Equal(other Effect) bool { return equalVariant(e, other) }

func (e EffectRestore) Clone() Effect           { return e }
func (e EffectRestore) Equal(other Effect) bool { return equalVariant(e, other) }

func (e EffectStartRuntime) Clone() Effect           { return e }
func (e EffectStartRuntime) Equal(other Effect) bool { return equalVariant(e, other) }

func (e EffectPublish) Clone() Effect           { return e }
func (e EffectPublish) Equal(other Effect) bool { return equalVariant(e, other) }

func (e EffectEnsureDurable) Clone() Effect           { return e }
func (e EffectEnsureDurable) Equal(other Effect) bool { return equalVariant(e, other) }

func (e EffectAwaitDurable) Clone() Effect           { return e }
func (e EffectAwaitDurable) Equal(other Effect) bool { return equalVariant(e, other) }

func (e EffectVerifyOwnership) Clone() Effect           { return e }
func (e EffectVerifyOwnership) Equal(other Effect) bool { return equalVariant(e, other) }

func (e EffectStopRuntime) Clone() Effect           { return e }
func (e EffectStopRuntime) Equal(other Effect) bool { return equalVariant(e, other) }

func (e EffectAbandonEvictionStop) Clone() Effect           { return e }
func (e EffectAbandonEvictionStop) Equal(other Effect) bool { return equalVariant(e, other) }

func (e EffectFireAlarm) Clone() Effect           { return e }
func (e EffectFireAlarm) Equal(other Effect) bool { return equalVariant(e, other) }

func (e EffectAbortAlarm) Clone() Effect           { return e }
func (e EffectAbortAlarm) Equal(other Effect) bool { return equalVariant(e, other) }

func (e EffectComplete) Clone() Effect           { return e }
func (e EffectComplete) Equal(other Effect) bool { return equalVariant(e, other) }

func (e EffectRelease) Clone() Effect           { return e }
func (e EffectRelease) Equal(other Effect) bool { return equalVariant(e, other) }

func (e EffectCompleteWorker) Clone() Effect           { return e }
func (e EffectCompleteWorker) Equal(other Effect) bool { return equalVariant(e, other) }

func (e EffectCloseWebSocket) Clone() Effect           { return e }
func (e EffectCloseWebSocket) Equal(other Effect) bool { return equalVariant(e, other) }

func (e EffectHalt) Clone() Effect           { return e }
func (e EffectHalt) Equal(other Effect) bool { return equalVariant(e, other) }

type LocalCell struct {
	Id    CellId
	Epoch Epoch
	Live  bool
}

func (c LocalCell) Compare(other LocalCell) int {
	if order := strings.Compare(c.Id, other.Id); order != 0 {
		return order
	}
	if order := cmp.Compare(c.Epoch, other.Epoch); order != 0 {
		return order
	}
	return compareBool(c.Live, other.Live)
}

type StopCause interface {
	isStopCause()
}

type StopCauseCleanup struct{}

type StopCauseEvict struct {
	Rebalance bool
}

type StopCauseFence struct{}

type StopCauseReset struct{}

type StopCauseSwap struct{}

func (StopCauseCleanup) isStopCause() {}
func (StopCauseEvict) isStopCause()   {}
func (StopCauseFence) isStopCause()   {}
func (StopCauseReset) isStopCause()   {}
func (StopCauseSwap) isStopCause()    {}
