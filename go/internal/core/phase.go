package core

import "github.com/Cell-Objects/mitosis-go/go/internal/core/option"

type Phase interface {
	isPhase()
}

type PhaseInactive struct{}

type PhaseWaitingActivation struct{}

type PhaseReadingOwner struct {
	Op OpId
}

type PhaseReadingNodeLease struct {
	Op           OpId
	Owner        OwnerRecord
	IssuedMs     uint64
	IssuedMonoMs uint64
}

type PhaseRecoveringOwnerLog struct {
	Op    OpId
	Owner OwnerRecord
}

type PhaseWaitingOwnerLogRecovery struct {
	Generation uint64
}

type PhaseReadingCapacity struct {
	Op           OpId
	Claim        Claim
	IssuedMonoMs uint64
}

type PhaseWaitingCapacity struct{}

type PhaseAcquiring struct {
	Op      OpId
	Claim   Claim
	Dormant bool
}

type PhaseReconcilingAcquire struct {
	Op      OpId
	Claim   Claim
	Dormant bool
}

type PhaseRestoring struct {
	Op   OpId
	Spec RestoreSpec
}

type PhaseStarting struct {
	Op    OpId
	Epoch Epoch
}

type PhasePublishing struct {
	Op    OpId
	Epoch Epoch
}

type PhaseEnsuringDurability struct {
	Op    OpId
	Epoch Epoch
}

type PhaseCleaning struct {
	Op    OpId
	Epoch Epoch
	Cause StopCause
}

type PhaseDormant struct {
	Epoch Epoch
}

type PhaseAdopting struct {
	Op            OpId
	ReleasedEpoch Epoch
}

type PhaseResident struct {
	Epoch Epoch
}

type PhaseRemote struct {
	Node         NodeId
	Addr         string
	Epoch        Epoch
	PeerProtocol uint16
	Cache        RemoteCache
}

type PhaseFenced struct{}

func (PhaseInactive) isPhase()                {}
func (PhaseWaitingActivation) isPhase()       {}
func (PhaseReadingOwner) isPhase()            {}
func (PhaseReadingNodeLease) isPhase()        {}
func (PhaseRecoveringOwnerLog) isPhase()      {}
func (PhaseWaitingOwnerLogRecovery) isPhase() {}
func (PhaseReadingCapacity) isPhase()         {}
func (PhaseWaitingCapacity) isPhase()         {}
func (PhaseAcquiring) isPhase()               {}
func (PhaseReconcilingAcquire) isPhase()      {}
func (PhaseRestoring) isPhase()               {}
func (PhaseStarting) isPhase()                {}
func (PhasePublishing) isPhase()              {}
func (PhaseEnsuringDurability) isPhase()      {}
func (PhaseCleaning) isPhase()                {}
func (PhaseDormant) isPhase()                 {}
func (PhaseAdopting) isPhase()                {}
func (PhaseResident) isPhase()                {}
func (PhaseRemote) isPhase()                  {}
func (PhaseFenced) isPhase()                  {}

type RemoteCache interface {
	isRemoteCache()
}

type RemoteCacheOwnerLease struct {
	Deadline RemoteLeaseDeadline
}

type RemoteCacheCapacitySample struct {
	SampledMs uint64
	Deadline  RemoteLeaseDeadline
}

type RemoteCacheUncached struct{}

func (RemoteCacheOwnerLease) isRemoteCache()     {}
func (RemoteCacheCapacitySample) isRemoteCache() {}
func (RemoteCacheUncached) isRemoteCache()       {}

type RestoreSpec struct {
	Epoch       Epoch
	Fresh       bool
	TookOver    bool
	ResumeLocal bool
	Prior       option.Opt[NodeId]
}

type Claim struct {
	Guard      CasGuard
	Epoch      Epoch
	Takeover   bool
	Prior      option.Opt[NodeId]
	Reconciles uint32
}

const MaxAcquireReconciles uint32 = 3
