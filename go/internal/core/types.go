package core

import (
	"github.com/Cell-Objects/mitosis-go/go/internal/core/coretypes"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
	"github.com/Cell-Objects/mitosis-go/go/internal/logtier"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/pressure"
)

type Ms = int64

type CellId = string
type NodeId = coretypes.NodeId
type RequestId = uint64
type WebSocketId = uint64
type OpId = uint64
type Epoch = coretypes.Epoch

type PresenceCell struct {
	Id    CellId
	Epoch Epoch
}

type ActivitySnapshot struct {
	Acquired             uint64
	Proxied              uint64
	ExpiredOwnerLeases   uint64
	Restored             uint64
	AdvancedEpochs       uint64
	HandedOff            uint64
	HandoffFailed        uint64
	Rebalanced           uint64
	RebalanceFailed      uint64
	RemoteRouteRefreshes uint64
	RemoteRouteRenewals  uint64
}

type PresenceSnapshot struct {
	Serving  bool
	Cells    []PresenceCell
	Activity ActivitySnapshot
}

func (s PresenceSnapshot) OwnedCells() uint {
	return uint(len(s.Cells))
}

func (s PresenceSnapshot) Clone() PresenceSnapshot {
	return PresenceSnapshot{
		Serving:  s.Serving,
		Cells:    cloneSlice(s.Cells),
		Activity: s.Activity,
	}
}

func (s PresenceSnapshot) Equal(other PresenceSnapshot) bool {
	return s.Serving == other.Serving &&
		equalSlice(s.Cells, other.Cells) &&
		s.Activity == other.Activity
}

type Config struct {
	MaxResident               uint
	MaxActivations            uint
	MaxEvictions              uint
	MaxReleases               uint
	MaxOutboundWebsockets     uint
	MaxOutboundPins           option.Opt[uint] `stepcodec:"omitzero"`
	OwnershipOnEvict          OwnershipOnEvict
	RequireNodeLease          bool
	PeerProtocol              uint16
	OperationDeadlineMs       option.Opt[uint64]
	OwnerLogRecoveryBackoffMs uint64
	OwnerLogRecoveryAttempts  uint32
	AlarmResidentMs           uint64
	IdleEvictMs               option.Opt[uint64]
	Pressure                  pressure.PressureConfig
}

type OwnerRecord struct {
	Node  option.Opt[NodeId]
	Epoch Epoch
	Etag  string
}

type NodeLeaseRecord struct {
	Node         NodeId
	Addr         string
	ExpiresMs    uint64
	PeerProtocol uint16
	Generation   string
	LogState     option.Opt[logtier.LogState]
	Etag         string
}

type CapacityPeer = coretypes.CapacityPeer

type AdoptedCell struct {
	Node         NodeId
	Addr         string
	Epoch        Epoch
	PeerProtocol uint16
}

type NodeLeaseSpec struct {
	Addr             string
	PeerProtocol     uint16
	Generation       string
	ResumeGeneration option.Opt[string]
	TtlMs            uint64
}

type CasGuard interface {
	isCasGuard()
}

type CasGuardAbsent struct{}

type CasGuardMatch struct {
	Etag string
}

func (CasGuardAbsent) isCasGuard() {}
func (CasGuardMatch) isCasGuard()  {}

type OwnershipOnEvict uint8

const (
	OwnershipOnEvictRelease OwnershipOnEvict = iota
	OwnershipOnEvictSticky
)

func (o OwnershipOnEvict) String() string {
	switch o {
	case OwnershipOnEvictRelease:
		return "Release"
	case OwnershipOnEvictSticky:
		return "Sticky"
	}
	return coretypes.UnknownVariant("OwnershipOnEvict", uint8(o))
}

type HaltReason uint8

const (
	HaltReasonNodeLeaseExpired HaltReason = iota
	HaltReasonNodeLeaseMissing
	HaltReasonNodeLeaseMismatch
)

func (r HaltReason) String() string {
	switch r {
	case HaltReasonNodeLeaseExpired:
		return "NodeLeaseExpired"
	case HaltReasonNodeLeaseMissing:
		return "NodeLeaseMissing"
	case HaltReasonNodeLeaseMismatch:
		return "NodeLeaseMismatch"
	}
	return coretypes.UnknownVariant("HaltReason", uint8(r))
}

type CasOutcome uint8

const (
	CasOutcomeApplied CasOutcome = iota
	CasOutcomeRejected
)

func (o CasOutcome) String() string {
	switch o {
	case CasOutcomeApplied:
		return "Applied"
	case CasOutcomeRejected:
		return "Rejected"
	}
	return coretypes.UnknownVariant("CasOutcome", uint8(o))
}

type RestoreOutcome struct {
	Restored bool
	Alarm    option.Opt[RestoredAlarm]
}

type RestoredAlarm struct {
	AtMs    int64
	Covered bool
}

type LeaseCasOutcome interface {
	isLeaseCasOutcome()
}

type LeaseCasOutcomeApplied struct {
	Etag string
}

type LeaseCasOutcomeRejected struct{}

func (LeaseCasOutcomeApplied) isLeaseCasOutcome()  {}
func (LeaseCasOutcomeRejected) isLeaseCasOutcome() {}

type Timer interface {
	isTimer()
}

type TimerNodeLeaseRenew struct {
	Generation uint64
}

type TimerNodeLeaseFence struct {
	Generation uint64
}

type TimerCellAlarm struct {
	Cell       CellId
	Generation uint64
}

type TimerOperationDeadline struct {
	Op OpId
}

type TimerQueuedActivation struct {
	Cell       CellId
	Generation uint64
}

type TimerOwnerLogRecoveryRetry struct {
	Cell       CellId
	Generation uint64
}

func (TimerNodeLeaseRenew) isTimer()        {}
func (TimerNodeLeaseFence) isTimer()        {}
func (TimerCellAlarm) isTimer()             {}
func (TimerOperationDeadline) isTimer()     {}
func (TimerQueuedActivation) isTimer()      {}
func (TimerOwnerLogRecoveryRetry) isTimer() {}

type Channel uint8

const (
	ChannelResponse Channel = iota
	ChannelFetch
	ChannelWsHibernatable
	ChannelWsSelf
	ChannelService
	ChannelCellRpc
	ChannelR2
	ChannelTcp
	ChannelQueue
	ChannelSync
)

func (c Channel) AsStr() string {
	switch c {
	case ChannelResponse:
		return "response"
	case ChannelFetch:
		return "fetch"
	case ChannelWsHibernatable:
		return "ws_hibernatable"
	case ChannelWsSelf:
		return "ws_self"
	case ChannelService:
		return "service"
	case ChannelCellRpc:
		return "cellrpc"
	case ChannelR2:
		return "r2"
	case ChannelTcp:
		return "tcp"
	case ChannelQueue:
		return "queue"
	case ChannelSync:
		return "sync"
	}
	return coretypes.UnknownVariant("Channel", uint8(c))
}

func (c Channel) String() string {
	switch c {
	case ChannelResponse:
		return "Response"
	case ChannelFetch:
		return "Fetch"
	case ChannelWsHibernatable:
		return "WsHibernatable"
	case ChannelWsSelf:
		return "WsSelf"
	case ChannelService:
		return "Service"
	case ChannelCellRpc:
		return "CellRpc"
	case ChannelR2:
		return "R2"
	case ChannelTcp:
		return "Tcp"
	case ChannelQueue:
		return "Queue"
	case ChannelSync:
		return "Sync"
	}
	return coretypes.UnknownVariant("Channel", uint8(c))
}

type ProofSource uint8

const (
	ProofSourceFleet ProofSource = iota
	ProofSourceBucket
)

func (s ProofSource) String() string {
	switch s {
	case ProofSourceFleet:
		return "Fleet"
	case ProofSourceBucket:
		return "Bucket"
	}
	return coretypes.UnknownVariant("ProofSource", uint8(s))
}

type Failure uint8

const (
	FailureDefinite Failure = iota
	FailureAmbiguous
)

func (f Failure) String() string {
	switch f {
	case FailureDefinite:
		return "Definite"
	case FailureAmbiguous:
		return "Ambiguous"
	}
	return coretypes.UnknownVariant("Failure", uint8(f))
}

type WebSocketKind uint8

const (
	WebSocketKindHibernatable WebSocketKind = iota
	WebSocketKindRegular
	WebSocketKindOutbound
)

func (k WebSocketKind) String() string {
	switch k {
	case WebSocketKindHibernatable:
		return "Hibernatable"
	case WebSocketKindRegular:
		return "Regular"
	case WebSocketKindOutbound:
		return "Outbound"
	}
	return coretypes.UnknownVariant("WebSocketKind", uint8(k))
}

type WakeHintScope uint8

const (
	WakeHintScopeOwned WakeHintScope = iota
	WakeHintScopeFleet
)

func (s WakeHintScope) String() string {
	switch s {
	case WakeHintScopeOwned:
		return "Owned"
	case WakeHintScopeFleet:
		return "Fleet"
	}
	return coretypes.UnknownVariant("WakeHintScope", uint8(s))
}

func cloneSlice[T any](s []T) []T {
	if s == nil {
		return nil
	}
	return append(make([]T, 0, len(s)), s...)
}

func equalSlice[T comparable](a, b []T) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func equalVariant[T comparable](a T, other any) bool {
	o, ok := other.(T)
	return ok && a == o
}

func compareBool(a, b bool) int {
	switch {
	case a == b:
		return 0
	case b:
		return -1
	}
	return 1
}

func (c Config) OutboundPins() uint {
	if limit, ok := c.MaxOutboundPins.Get(); ok {
		return limit
	}
	return pressure.OutboundPins(option.Some(c.MaxResident), 0)
}

func (c Config) MayPinOutbound(pinned uint) bool {
	if limit, ok := c.MaxOutboundPins.Get(); ok {
		return pinned < limit
	}
	return pressure.MayPinOutbound(pinned, option.Some(c.MaxResident))
}
