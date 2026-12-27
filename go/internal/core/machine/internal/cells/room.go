package cells

import (
	"slices"

	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
	"github.com/Cell-Objects/mitosis-go/go/internal/services/wake"
)

type Room struct {
	Phase        Phase
	Release      option.Opt[core.OpId]
	ReleaseIsOld bool
	Alarm        Alarm
	AlarmSource  option.Opt[wake.PublicationId]
	Called       bool
	Asleep       AsleepSockets
	Use          Use
	PassedOver   bool
}

type Use struct {
	LastMonoMs    uint64
	LastRequest   core.RequestId
	Requests      uint64
	RefusedMonoMs option.Opt[uint64]
}

func newRoom() Room { return Room{Phase: Inactive{}, Alarm: NoAlarm{}} }

func (r Room) ReleaseOp() option.Opt[core.OpId] {
	if moving, ok := r.Phase.(HandingOff); ok {
		return option.Some(moving.Op)
	}
	return r.Release
}

func (r Room) sockets() int { return r.live().Len() + r.Asleep.Len() }

func (r Room) live() LiveSockets {
	if running, ok := running(r.Phase); ok {
		return running.Live
	}
	return LiveSockets{}
}

func (r Room) firing() (Firing, bool) {
	firing, ok := r.Alarm.(Firing)
	return firing, ok
}

func (r Room) clone() Room {
	r.Asleep = r.Asleep.clone()
	if held, ok := running(r.Phase); ok {
		held.Live = held.Live.clone()
		r.Phase = withRunning(r.Phase, held)
	}
	switch p := r.Phase.(type) {
	case EnsuringDurability:
		p.Eviction.Notify = slices.Clone(p.Eviction.Notify)
		r.Phase = p
	case Cleaning:
		if evict, ok := p.Stop.(Evict); ok {
			evict.Eviction.Notify = slices.Clone(evict.Eviction.Notify)
			p.Stop = evict
			r.Phase = p
		}
	case Inactive, WaitingActivation, ReadingOwner, ReadingNodeLease, RecoveringOwnerLog, WaitingOwnerLogRecovery,
		ReadingCapacity, WaitingCapacity, Acquiring, ReconcilingAcquire, Restoring, Starting, Publishing,
		Resident, Quiescing, Swapping, Dormant, HandingOff, Adopting, Remote, Fenced:
	}
	return r
}
