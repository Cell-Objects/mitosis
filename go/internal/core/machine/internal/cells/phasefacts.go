package cells

import (
	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
)

func running(phase Phase) (Running, bool) {
	switch p := phase.(type) {
	case Resident:
		return p.Running, true
	case Quiescing:
		return p.Running, true
	case Swapping:
		return p.Running, true
	case EnsuringDurability:
		return p.Running, true
	case Inactive, WaitingActivation, ReadingOwner, ReadingNodeLease, RecoveringOwnerLog, WaitingOwnerLogRecovery,
		ReadingCapacity, WaitingCapacity, Acquiring, ReconcilingAcquire, Restoring, Starting, Publishing, Cleaning,
		Dormant, HandingOff, Adopting, Remote, Fenced:
		return Running{}, false
	}
	panic("cells: unknown Phase")
}

func withRunning(phase Phase, now Running) Phase {
	switch p := phase.(type) {
	case Resident:
		p.Running = now
		return p
	case Quiescing:
		p.Running = now
		return p
	case Swapping:
		p.Running = now
		return p
	case EnsuringDurability:
		p.Running = now
		return p
	case Inactive, WaitingActivation, ReadingOwner, ReadingNodeLease, RecoveringOwnerLog, WaitingOwnerLogRecovery,
		ReadingCapacity, WaitingCapacity, Acquiring, ReconcilingAcquire, Restoring, Starting, Publishing, Cleaning,
		Dormant, HandingOff, Adopting, Remote, Fenced:
		return phase
	}
	panic("cells: unknown Phase")
}

func runOf(phase Phase) (Run, bool) {
	switch p := phase.(type) {
	case Publishing:
		return p.Run, true
	case Cleaning:
		return p.Run, true
	case Resident, Quiescing, Swapping, EnsuringDurability:
		now, _ := running(phase)
		return now.Run, true
	case Inactive, WaitingActivation, ReadingOwner, ReadingNodeLease, RecoveringOwnerLog, WaitingOwnerLogRecovery,
		ReadingCapacity, WaitingCapacity, Acquiring, ReconcilingAcquire, Restoring, Starting,
		Dormant, HandingOff, Adopting, Remote, Fenced:
		return Run{}, false
	}
	panic("cells: unknown Phase")
}

func phaseOp(phase Phase) option.Opt[core.OpId] {
	switch p := phase.(type) {
	case ReadingOwner:
		return option.Some(p.Op)
	case ReadingNodeLease:
		return option.Some(p.Op)
	case RecoveringOwnerLog:
		return option.Some(p.Op)
	case ReadingCapacity:
		return option.Some(p.Op)
	case Acquiring:
		return option.Some(p.Op)
	case ReconcilingAcquire:
		return option.Some(p.Op)
	case Restoring:
		return option.Some(p.Op)
	case Starting:
		return option.Some(p.Op)
	case Publishing:
		return option.Some(p.Op)
	case EnsuringDurability:
		return option.Some(p.Op)
	case Cleaning:
		return option.Some(p.Op)
	case Adopting:
		return option.Some(p.Op)
	case Inactive, WaitingActivation, WaitingOwnerLogRecovery, WaitingCapacity, Resident, Quiescing, Swapping,
		Dormant, HandingOff, Remote, Fenced:
		return option.None[core.OpId]()
	}
	panic("cells: unknown Phase")
}

func ownedEpoch(phase Phase) option.Opt[core.Epoch] {
	switch p := phase.(type) {
	case Restoring:
		return option.Some(p.Spec.Epoch)
	case Starting:
		return option.Some(p.Epoch)
	case Publishing, Resident, Quiescing, Swapping, EnsuringDurability, Cleaning:
		run, _ := runOf(phase)
		return option.Some(run.Epoch)
	case Dormant:
		return option.Some(p.Epoch)
	case HandingOff:
		return option.Some(p.Epoch)
	case Inactive, WaitingActivation, ReadingOwner, ReadingNodeLease, RecoveringOwnerLog, WaitingOwnerLogRecovery,
		ReadingCapacity, WaitingCapacity, Acquiring, ReconcilingAcquire, Adopting, Remote, Fenced:
		return option.None[core.Epoch]()
	}
	panic("cells: unknown Phase")
}

func heldEpoch(phase Phase) option.Opt[core.Epoch] {
	switch p := phase.(type) {
	case WaitingActivation:
		switch start := p.Start.(type) {
		case ReadOwner:
			return start.Road.Held
		case Resume:
			return option.None[core.Epoch]()
		}
		panic("cells: unknown Start")
	case ReadingOwner:
		return p.Road.Held
	case ReadingNodeLease:
		return p.Road.Held
	case RecoveringOwnerLog:
		return p.Road.Held
	case WaitingOwnerLogRecovery:
		return p.Road.Held
	case ReadingCapacity:
		return p.Road.Held
	case WaitingCapacity:
		return p.Held
	case Acquiring:
		return p.Road.Held
	case ReconcilingAcquire:
		return p.Road.Held
	case Inactive, Restoring, Starting, Publishing, Resident, Quiescing, Swapping, EnsuringDurability, Cleaning,
		Dormant, HandingOff, Adopting, Remote, Fenced:
		return ownedEpoch(phase)
	}
	panic("cells: unknown Phase")
}

func takesPlace(phase Phase) bool {
	switch p := phase.(type) {
	case Acquiring:
		return !p.Dormant
	case ReconcilingAcquire:
		return !p.Dormant
	case Restoring, Starting, Publishing, Resident, Quiescing, Swapping, EnsuringDurability, Cleaning:
		return true
	case Inactive, WaitingActivation, ReadingOwner, ReadingNodeLease, RecoveringOwnerLog, WaitingOwnerLogRecovery,
		ReadingCapacity, WaitingCapacity, Dormant, HandingOff, Adopting, Remote, Fenced:
		return false
	}
	panic("cells: unknown Phase")
}

func takesStartPlace(phase Phase) bool {
	switch p := phase.(type) {
	case ReadingOwner, ReadingNodeLease, RecoveringOwnerLog, ReadingCapacity, WaitingCapacity, Acquiring,
		ReconcilingAcquire, Restoring:
		return true
	case Starting:
		return isCold(p.Via)
	case Publishing:
		return isCold(p.Via)
	case Cleaning:
		switch stop := p.Stop.(type) {
		case CleanUp:
			return stop.Cold
		case Evict, Swap, Reset:
			return false
		}
		panic("cells: unknown Stop")
	case Inactive, WaitingActivation, WaitingOwnerLogRecovery, Resident, Quiescing, Swapping, EnsuringDurability,
		Dormant, HandingOff, Adopting, Remote, Fenced:
		return false
	}
	panic("cells: unknown Phase")
}

func renews(phase Phase) bool {
	switch p := phase.(type) {
	case Swapping:
		return true
	case Cleaning:
		_, swap := p.Stop.(Swap)
		return swap
	case Starting:
		return !isCold(p.Via)
	case Publishing:
		return !isCold(p.Via)
	case Inactive, WaitingActivation, ReadingOwner, ReadingNodeLease, RecoveringOwnerLog, WaitingOwnerLogRecovery,
		ReadingCapacity, WaitingCapacity, Acquiring, ReconcilingAcquire, Restoring, Resident, Quiescing,
		EnsuringDurability, Dormant, HandingOff, Adopting, Remote, Fenced:
		return false
	}
	panic("cells: unknown Phase")
}

func isCold(via Via) bool {
	switch via.(type) {
	case Cold:
		return true
	case InPlace:
		return false
	}
	panic("cells: unknown Via")
}

func eviction(phase Phase) (Eviction, bool) {
	switch p := phase.(type) {
	case EnsuringDurability:
		return p.Eviction, true
	case Cleaning:
		switch stop := p.Stop.(type) {
		case Evict:
			return stop.Eviction, true
		case CleanUp, Swap, Reset:
			return Eviction{}, false
		}
		panic("cells: unknown Stop")
	case Inactive, WaitingActivation, ReadingOwner, ReadingNodeLease, RecoveringOwnerLog, WaitingOwnerLogRecovery,
		ReadingCapacity, WaitingCapacity, Acquiring, ReconcilingAcquire, Restoring, Starting, Publishing,
		Resident, Quiescing, Swapping, Dormant, HandingOff, Adopting, Remote, Fenced:
		return Eviction{}, false
	}
	panic("cells: unknown Phase")
}

func resumes(phase Phase) bool {
	switch p := phase.(type) {
	case WaitingActivation:
		switch p.Start.(type) {
		case Resume:
			return true
		case ReadOwner:
			return false
		}
		panic("cells: unknown Start")
	case WaitingCapacity:
		switch next := p.Next.(type) {
		case Restore:
			return next.Spec.ResumeLocal
		case Claim:
			return false
		}
		panic("cells: unknown Next")
	case Restoring:
		return p.Spec.ResumeLocal
	case Starting:
		return resumesVia(p.Via)
	case Publishing:
		return resumesVia(p.Via)
	case Inactive, ReadingOwner, ReadingNodeLease, RecoveringOwnerLog, WaitingOwnerLogRecovery, ReadingCapacity,
		Acquiring, ReconcilingAcquire, Resident, Quiescing, Swapping, EnsuringDurability, Cleaning, Dormant,
		HandingOff, Adopting, Remote, Fenced:
		return false
	}
	panic("cells: unknown Phase")
}

func resumesVia(via Via) bool {
	switch v := via.(type) {
	case Cold:
		return v.Resume
	case InPlace:
		return false
	}
	panic("cells: unknown Via")
}

func confirms(phase Phase) bool {
	switch p := phase.(type) {
	case WaitingActivation:
		switch start := p.Start.(type) {
		case ReadOwner:
			return start.Confirm
		case Resume:
			return false
		}
		panic("cells: unknown Start")
	case ReadingOwner:
		return p.Confirm
	case Inactive, ReadingNodeLease, RecoveringOwnerLog, WaitingOwnerLogRecovery, ReadingCapacity, WaitingCapacity,
		Acquiring, ReconcilingAcquire, Restoring, Starting, Publishing, Resident, Quiescing, Swapping,
		EnsuringDurability, Cleaning, Dormant, HandingOff, Adopting, Remote, Fenced:
		return false
	}
	panic("cells: unknown Phase")
}

func lostHere(phase Phase) bool {
	switch p := phase.(type) {
	case Inactive:
		return p.LostHere
	case WaitingActivation:
		switch start := p.Start.(type) {
		case ReadOwner:
			return start.LostHere
		case Resume:
			return false
		}
		panic("cells: unknown Start")
	case ReadingOwner:
		return p.LostHere
	case WaitingCapacity:
		return p.LostHere
	case Acquiring:
		return p.LostHere
	case ReconcilingAcquire:
		return p.LostHere
	case ReadingNodeLease, RecoveringOwnerLog, WaitingOwnerLogRecovery, ReadingCapacity, Restoring, Starting,
		Publishing, Resident, Quiescing, Swapping, EnsuringDurability, Cleaning, Dormant, HandingOff, Adopting,
		Remote, Fenced:
		return false
	}
	panic("cells: unknown Phase")
}

func recoveries(phase Phase) uint32 {
	switch p := phase.(type) {
	case WaitingActivation:
		switch start := p.Start.(type) {
		case ReadOwner:
			return start.Road.Recoveries
		case Resume:
			return 0
		}
		panic("cells: unknown Start")
	case ReadingOwner:
		return p.Road.Recoveries
	case ReadingNodeLease:
		return p.Road.Recoveries
	case RecoveringOwnerLog:
		return p.Road.Recoveries
	case WaitingOwnerLogRecovery:
		return p.Road.Recoveries
	case ReadingCapacity:
		return p.Road.Recoveries
	case WaitingCapacity:
		switch next := p.Next.(type) {
		case Claim:
			return next.Recoveries
		case Restore:
			return 0
		}
		panic("cells: unknown Next")
	case Acquiring:
		return p.Road.Recoveries
	case ReconcilingAcquire:
		return p.Road.Recoveries
	case Inactive, Restoring, Starting, Publishing, Resident, Quiescing, Swapping, EnsuringDurability, Cleaning,
		Dormant, HandingOff, Adopting, Remote, Fenced:
		return 0
	}
	panic("cells: unknown Phase")
}
