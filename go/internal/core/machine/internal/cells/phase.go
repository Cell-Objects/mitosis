package cells

import (
	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
)

type Phase interface{ isPhase() }

type noCompare [0]func()

type (
	Inactive struct {
		_        noCompare
		LostHere bool
	}

	WaitingActivation struct {
		_     noCompare
		Seq   uint64
		Watch option.Opt[uint64]
		Start Start
	}

	ReadingOwner struct {
		_        noCompare
		Op       core.OpId
		Road     Road
		LostHere bool
		Confirm  bool
	}

	ReadingNodeLease struct {
		_                      noCompare
		Op                     core.OpId
		Owner                  core.OwnerRecord
		IssuedMs, IssuedMonoMs uint64
		Road                   Road
	}

	RecoveringOwnerLog struct {
		_     noCompare
		Op    core.OpId
		Owner core.OwnerRecord
		Road  Road
	}

	WaitingOwnerLogRecovery struct {
		_     noCompare
		Timer uint64
		Road  Road
	}

	ReadingCapacity struct {
		_            noCompare
		Op           core.OpId
		Claim        core.Claim
		IssuedMonoMs uint64
		Road         Road
	}

	WaitingCapacity struct {
		_        noCompare
		Seq      uint64
		Watch    option.Opt[uint64]
		Held     option.Opt[core.Epoch]
		LostHere bool
		Next     Next
	}

	Acquiring struct {
		_        noCompare
		Op       core.OpId
		Claim    core.Claim
		Dormant  bool
		Road     Road
		LostHere bool
	}

	ReconcilingAcquire struct {
		_        noCompare
		Op       core.OpId
		Claim    core.Claim
		Dormant  bool
		Road     Road
		LostHere bool
	}

	Restoring struct {
		_    noCompare
		Op   core.OpId
		Spec core.RestoreSpec
	}

	Starting struct {
		_        noCompare
		Op       core.OpId
		Epoch    core.Epoch
		Via      Via
		TimedOut bool
	}

	Publishing struct {
		_   noCompare
		Op  core.OpId
		Run Run
		Via Via
	}

	Resident struct {
		_ noCompare
		Running
	}

	Quiescing struct {
		_ noCompare
		Running
	}

	Swapping struct {
		_ noCompare
		Running
		Cut bool
	}

	EnsuringDurability struct {
		_  noCompare
		Op core.OpId
		Running
		Eviction Eviction
	}

	Cleaning struct {
		_    noCompare
		Op   core.OpId
		Run  Run
		Stop Stop
	}

	Dormant struct {
		_           noCompare
		Epoch       core.Epoch
		OwesRestore bool
	}

	HandingOff struct {
		_     noCompare
		Op    core.OpId
		Epoch core.Epoch
	}

	Adopting struct {
		_             noCompare
		Op            core.OpId
		ReleasedEpoch core.Epoch
		Rebalance     bool
	}

	Remote struct {
		_            noCompare
		Node         core.NodeId
		Addr         string
		Epoch        core.Epoch
		PeerProtocol uint16
		Cache        core.RemoteCache
	}

	Fenced struct{ _ noCompare }
)

func (Inactive) isPhase()                {}
func (WaitingActivation) isPhase()       {}
func (ReadingOwner) isPhase()            {}
func (ReadingNodeLease) isPhase()        {}
func (RecoveringOwnerLog) isPhase()      {}
func (WaitingOwnerLogRecovery) isPhase() {}
func (ReadingCapacity) isPhase()         {}
func (WaitingCapacity) isPhase()         {}
func (Acquiring) isPhase()               {}
func (ReconcilingAcquire) isPhase()      {}
func (Restoring) isPhase()               {}
func (Starting) isPhase()                {}
func (Publishing) isPhase()              {}
func (Resident) isPhase()                {}
func (Quiescing) isPhase()               {}
func (Swapping) isPhase()                {}
func (EnsuringDurability) isPhase()      {}
func (Cleaning) isPhase()                {}
func (Dormant) isPhase()                 {}
func (HandingOff) isPhase()              {}
func (Adopting) isPhase()                {}
func (Remote) isPhase()                  {}
func (Fenced) isPhase()                  {}
