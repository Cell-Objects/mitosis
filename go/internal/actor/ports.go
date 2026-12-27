package actor

import (
	"context"
	"errors"

	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
	"github.com/Cell-Objects/mitosis-go/go/internal/logtier"
	policyoutcome "github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/protocol"
	"github.com/Cell-Objects/mitosis-go/go/internal/services/wake"
)

type Clock interface {
	WallMs() uint64
	MonoMs() uint64
}

type Env interface {
	Clock
	Sleep(ctx context.Context, ms uint64) error
	Go(ctx context.Context, fn func(context.Context)) Task
	NewMutex() Mutex
}

type Task interface {
	Wait(ctx context.Context, ms option.Opt[uint64]) bool
	Cancel()
}

type Mutex interface {
	Lock(ctx context.Context) error
	Unlock()
}

type IDs interface {
	NextRequest() uint64
}

type Placement struct {
	Heap       core.HeapId
	Generation uint64
	Engine     string
}

type ClientRequestID uint64

type Engine interface {
	Start(ctx context.Context, cell string, epoch uint64, fresh bool) (Placement, error)
	Publish(ctx context.Context, cell string, epoch uint64) error
	SwapOut(ctx context.Context, cell string, epoch uint64) error
	Stop(ctx context.Context, cell string, epoch uint64, mode StopMode) (option.Opt[uint64], error)
	FireAlarm(ctx context.Context, op core.OpId, cell string, epoch uint64, scheduledMs int64) (core.AlarmFinishedOutcome, error)

	StopComes(cell string)
	AbortAlarm(cell string, op core.OpId, reason CancelReason)
	AbortRequest(id ClientRequestID, reason CancelReason)
}

type Replica interface {
	LocalCells(ctx context.Context) ([]core.LocalCell, error)
	Restore(ctx context.Context, cell string, spec core.RestoreSpec) (core.RestoreOutcome, error)
	EnsureDurable(ctx context.Context, cell string, epoch uint64, revocable bool) error
	AwaitDurable(ctx context.Context, cell string, epoch, position uint64) (uint64, core.ProofSource, error)
	Close(ctx context.Context, request CloseRequest) error
	LostItsProof(cell string, epoch uint64) bool
}

type StopMode uint8

const (
	StopEvict StopMode = iota
	StopRebase
	StopCloseInPlace
	StopDiscard
)

func (m StopMode) String() string {
	switch m {
	case StopEvict:
		return "evict"
	case StopRebase:
		return "rebase"
	case StopCloseInPlace:
		return "close_in_place"
	case StopDiscard:
		return "discard"
	}
	return "unknown"
}

type CloseRequest struct {
	Cell          string
	Epoch         uint64
	Mode          StopMode
	PreserveLocal bool
	FinalPosition option.Opt[uint64]
	Abandon       *EvictionAbandon
	FailedStart   bool
}

var ErrEvictionAbandoned = errors.New("eviction abandoned for a waiting request")

var ErrStopLostItsProof = errors.New("the stop lost its proof: the activation, or a facet of it, has ended, and not all of its saves are in the bucket for sure")

var ErrReported = errors.New("reported by its port")

type Ownership interface {
	ReadOwner(ctx context.Context, cell string) policyoutcome.Read[core.OwnerRecord]
	ReadOwnerForClaim(ctx context.Context, cell string) policyoutcome.Read[core.OwnerRecord]
	ReadNodeLease(ctx context.Context, node string) policyoutcome.Read[core.NodeLeaseRecord]
	CasOwner(ctx context.Context, cell string, guard core.CasGuard, epoch uint64) (core.CasOutcome, error)
	ReleaseOwner(ctx context.Context, cell string, epoch uint64) (core.CasOutcome, error)
	CapacityPeers(ctx context.Context) ([]core.CapacityPeer, error)
	CapacityView(ctx context.Context) (sampledMs uint64, peers []core.CapacityPeer, err error)
}

type Stamp func(option.Opt[logtier.LogState]) error

var ErrAttemptOver = errors.New("the lease attempt has already been reported")

var ErrNotCommitted = errors.New("the lease write did not commit")

type NodeLease interface {
	ReadSelf(ctx context.Context, op core.OpId, authorityExpiresMs option.Opt[uint64]) core.EventSelfNodeLeaseRead
	Write(ctx context.Context, op core.OpId, guard core.CasGuard, record core.NodeLeaseRecord, authorityExpiresMs option.Opt[uint64]) core.EventNodeLeaseCasCompleted
}

type LeaseStore interface {
	ReadSelf(ctx context.Context, node string) policyoutcome.Read[core.NodeLeaseRecord]
	Cas(ctx context.Context, guard core.CasGuard, record core.NodeLeaseRecord, stamp Stamp) (core.LeaseCasOutcome, error)
}

type LogRecovery interface {
	EnsureRecovered(ctx context.Context, owner string) error
}

type Peers interface {
	Handoff(ctx context.Context, target core.AdoptedCell, request HandoffRequest) (HandoffAttempt, error)
}

type Wake interface {
	Cover(ctx context.Context, cell string, alarm wake.AlarmSnapshot) error
}

type Alarms interface {
	WithAlarm(cell string, fn func(alarm wake.AlarmSnapshot, covered bool))
	Coverage(cell string) (alarm wake.AlarmSnapshot, covered, open bool)
	ConfirmCovered(cell string)
}

type Frames interface {
	Emit()
	Refuse()
}

type Sockets interface {
	Close(id uint64, code uint16, reason string)
	CloseScope(cell string, code uint16, reason string)
	Unregister(id uint64)
}

type LoadBoard interface {
	Store(NodeLoad)
	AddShed()
}

type (
	HandoffRequest  = protocol.HandoffRequest
	HandoffResponse = protocol.HandoffResponse
)

type HandoffAttempt interface{ isHandoffAttempt() }

type HandoffAccepted struct{ Owner core.AdoptedCell }

type HandoffCurrentOwner struct{ Owner core.AdoptedCell }

type HandoffRefused struct{}

func (HandoffAccepted) isHandoffAttempt()     {}
func (HandoffCurrentOwner) isHandoffAttempt() {}
func (HandoffRefused) isHandoffAttempt()      {}

func ReadHandoffResponse(status int, response HandoffResponse) HandoffAttempt {
	owner := core.AdoptedCell{
		Node:         response.Node,
		Addr:         response.Addr,
		Epoch:        response.Epoch,
		PeerProtocol: response.PeerProtocol,
	}
	switch {
	case status == 200 && response.Published:
		return HandoffAccepted{Owner: owner}
	case status == 409 && !response.Published:
		return HandoffCurrentOwner{Owner: owner}
	}
	return HandoffRefused{}
}

type CancelReason uint8

const (
	CancelDisconnected CancelReason = iota + 1
	CancelAborted
	CancelStopping
)

func (r CancelReason) String() string {
	switch r {
	case CancelDisconnected:
		return "disconnected"
	case CancelAborted:
		return "aborted"
	case CancelStopping:
		return "stopping"
	}
	return "none"
}
