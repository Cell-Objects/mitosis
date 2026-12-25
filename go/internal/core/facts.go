package core

import (
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/pressure"
	"github.com/Cell-Objects/mitosis-go/go/internal/services/wake"
)

type Facts struct {
	Node             NodeId
	Config           Config
	Fenced           bool
	Draining         bool
	DrainTableVisits uint64
	Resuming         bool
	Confirming       bool
	NextOp           OpId
	NextTimer        uint64

	Cells     []CellFacts
	Lists     CellListFacts
	Requests  RequestFacts
	Gate      GateFacts
	Placement PlacementFacts
	Authority AuthorityFacts

	RetiredRuntimeOps []RetiredFacts
	WorkerCursor      option.Opt[CellId]
	Activity          ActivitySnapshot

	NowMs, NowMonoMs, WallMs uint64

	Pressure    PressureFacts
	Generations GenerationFacts
}

type CellFacts struct {
	Id    CellId
	Phase Phase

	ProvenEpoch, ProvenPosition option.Opt[uint64]
	Saves                       option.Opt[SavesFacts]
	OwnerLogRecoveryAttempts    uint32
	Quiescing                   bool
	Requests                    []RequestId
	Websockets                  []SocketFacts
	WaitingForClaim             option.Opt[Claim]
	WaitingForRestore           option.Opt[RestoreSpec]
	WaitingToReadOwner          bool
	WaitingToRestore            option.Opt[RestoreSpec]
	Releasing                   option.Opt[OpId]
	EvictRebalance              bool
	HeldEpoch                   option.Opt[Epoch]
	Handoff                     bool
	Armed                       option.Opt[ArmedFacts]
	Firing                      option.Opt[FiringFacts]
	AlarmSource                 option.Opt[wake.PublicationId]
	AlarmWake                   bool
	ResumeDemand                bool
	RestoreOwed                 bool
	LostHere                    bool
	Confirming                  bool
	EvictionRefusedMonoMs       option.Opt[uint64]
	Isolate                     option.Opt[HeapId]
	Generation                  uint64
	Swapping                    bool
	SwapCancelled               bool
	QueuedGeneration            option.Opt[uint64]
	LastUsedMonoMs              uint64
	LastUsedRequest             RequestId
	LocalRequestCount           uint64
}

type (
	SavesFacts struct {
		Position uint64
		Proof    option.Opt[OpId]
		Asked    uint64
	}
	SocketFacts struct {
		Id   WebSocketId
		Kind WebSocketKind
	}
	ArmedFacts struct {
		AtMs       int64
		Generation uint64
		Covered    bool
	}
	FiringFacts struct {
		Op              OpId
		AtMs            int64
		Generation      uint64
		Covered         bool
		Observed        option.Opt[wake.AlarmSnapshot]
		ObservedCovered bool
	}
	RetiredFacts struct {
		Op    OpId
		Cell  CellId
		Epoch Epoch
	}
	OpFacts struct {
		Op   OpId
		Cell CellId
	}
	CountFacts struct {
		Id    string
		Count uint64
	}
)

type CellListFacts struct {
	Quiescing, Releasing, Adopting, Resuming, Confirming []CellId
	ActivationQueue, CapacityQueue                       []CellId
	ActivationPermits, EvictionPermits                   []CellId
	Ops                                                  []OpFacts
	TimedOutStarts                                       []OpId
	EvictionNotify                                       []NotifyFacts
	Occupied                                             uint
}

type NotifyFacts struct {
	Op       OpId
	Requests []RequestId
}

type RequestFacts struct {
	Waiting, Active                              []RequestCell
	AdmittedGates, GatePinned, Capacity, Handoff []RequestId
	ActiveOfCell, GatesOfCell                    []CountFacts
}

type RequestCell struct {
	Request RequestId
	Cell    CellId
}

type GateFacts struct {
	Barriers   []BarrierFacts
	SaveProofs []RetiredFacts
}

type BarrierFacts struct {
	Op        OpId
	Cell      CellId
	Epoch     Epoch
	Position  uint64
	Output    option.Opt[HeldFacts]
	Alarm     option.Opt[AlarmEndFacts]
	Followers []HeldFacts
}

type (
	HeldFacts struct {
		Request RequestId
		Channel Channel
	}
	AlarmEndFacts struct {
		Op       OpId
		Snapshot wake.AlarmSnapshot
		Covered  bool
	}
)

type PlacementFacts struct {
	Reservations, Samples, Rejections []CountFacts
	Leases                            []CachedLeaseFacts
	Sampled                           []SampledLeaseFacts
}

type (
	CachedLeaseFacts struct {
		Node     NodeId
		Record   NodeLeaseRecord
		Deadline RemoteLeaseDeadline
	}
	SampledLeaseFacts struct {
		Node         NodeId
		Addr         string
		PeerProtocol uint16
		Deadline     RemoteLeaseDeadline
	}
)

type AuthorityStage string

const (
	AuthorityUnstarted AuthorityStage = "Unstarted"
	AuthorityReading   AuthorityStage = "Reading"
	AuthorityWriting   AuthorityStage = "Writing"
	AuthorityHeld      AuthorityStage = "Held"
	AuthorityRetrying  AuthorityStage = "Retrying"
	AuthorityFailed    AuthorityStage = "Failed"
	AuthorityFenced    AuthorityStage = "Fenced"
)

type AuthorityFacts struct {
	Stage        AuthorityStage
	Op           OpId
	Pending      option.Opt[PendingLease]
	Held         option.Opt[HeldLease]
	RetrySpec    option.Opt[NodeLeaseSpec]
	RetryTimer   uint64
	NudgePending bool
}

type (
	HeldLease struct {
		Spec              NodeLeaseSpec
		Record            NodeLeaseRecord
		LastOkMonoMs      uint64
		LastAttemptMonoMs uint64
		TimerGeneration   uint64
		Unresolved        []NodeLeaseRecord
	}
	PendingLease struct {
		Spec         NodeLeaseSpec
		Desired      NodeLeaseRecord
		Prior        option.Opt[HeldLease]
		ReadbackOnly bool
		AnchorMonoMs uint64
		ResumeLocal  bool
	}
)

type PressureFacts struct {
	ShedFloor      uint
	Cut            option.Opt[ShedCutFacts]
	Latches        pressure.Latches
	Shedding       bool
	MemoryHeadroom bool
	ShedReason     option.Opt[string]
}

type ShedCutFacts struct {
	Metric pressure.Metric
	Bytes  uint64
	Cells  uint
}

type GenerationFacts struct {
	Current       uint64
	ChangedMonoMs uint64
	MaxAgeMs      uint64
	EagerClasses  []string
	Dedicated     bool
	Targets       []GenerationTargetFacts
}

type GenerationTargetFacts struct {
	App, Id, ChangedMonoMs, MaxAgeMs uint64
	EagerClasses                     []string
}
