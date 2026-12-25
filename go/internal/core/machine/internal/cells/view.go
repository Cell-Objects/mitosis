package cells

import "github.com/Cell-Objects/mitosis-go/go/internal/core"

func View(phase Phase) core.Phase {
	switch p := phase.(type) {
	case Inactive:
		return core.PhaseInactive{}
	case WaitingActivation:
		return core.PhaseWaitingActivation{}
	case ReadingOwner:
		return core.PhaseReadingOwner{Op: p.Op}
	case ReadingNodeLease:
		return core.PhaseReadingNodeLease{Op: p.Op, Owner: p.Owner, IssuedMs: p.IssuedMs, IssuedMonoMs: p.IssuedMonoMs}
	case RecoveringOwnerLog:
		return core.PhaseRecoveringOwnerLog{Op: p.Op, Owner: p.Owner}
	case WaitingOwnerLogRecovery:
		return core.PhaseWaitingOwnerLogRecovery{Generation: p.Timer}
	case ReadingCapacity:
		return core.PhaseReadingCapacity{Op: p.Op, Claim: p.Claim, IssuedMonoMs: p.IssuedMonoMs}
	case WaitingCapacity:
		return core.PhaseWaitingCapacity{}
	case Acquiring:
		return core.PhaseAcquiring{Op: p.Op, Claim: p.Claim, Dormant: p.Dormant}
	case ReconcilingAcquire:
		return core.PhaseReconcilingAcquire{Op: p.Op, Claim: p.Claim, Dormant: p.Dormant}
	case Restoring:
		return core.PhaseRestoring{Op: p.Op, Spec: p.Spec}
	case Starting:
		return core.PhaseStarting{Op: p.Op, Epoch: p.Epoch}
	case Publishing:
		return core.PhasePublishing{Op: p.Op, Epoch: p.Run.Epoch}
	case Resident:
		return core.PhaseResident{Epoch: p.Run.Epoch}
	case Quiescing:
		return core.PhaseResident{Epoch: p.Run.Epoch}
	case Swapping:
		return core.PhaseResident{Epoch: p.Run.Epoch}
	case EnsuringDurability:
		return core.PhaseEnsuringDurability{Op: p.Op, Epoch: p.Run.Epoch}
	case Cleaning:
		return core.PhaseCleaning{Op: p.Op, Epoch: p.Run.Epoch, Cause: viewStop(p.Stop)}
	case Dormant:
		return core.PhaseDormant{Epoch: p.Epoch}
	case HandingOff:
		return core.PhaseDormant{Epoch: p.Epoch}
	case Adopting:
		return core.PhaseAdopting{Op: p.Op, ReleasedEpoch: p.ReleasedEpoch}
	case Remote:
		return core.PhaseRemote{Node: p.Node, Addr: p.Addr, Epoch: p.Epoch, PeerProtocol: p.PeerProtocol, Cache: p.Cache}
	case Fenced:
		return core.PhaseFenced{}
	}
	panic("cells: unknown Phase")
}

func viewStop(stop Stop) core.StopCause {
	switch s := stop.(type) {
	case Evict:
		return core.StopCauseEvict{Rebalance: s.Eviction.Rebalance}
	case CleanUp:
		return core.StopCauseCleanup{}
	case Swap:
		return core.StopCauseSwap{}
	case Reset:
		return core.StopCauseReset{}
	}
	panic("cells: unknown Stop")
}
