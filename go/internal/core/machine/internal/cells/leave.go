package cells

import (
	"slices"

	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
)

func stays(phase Phase) (Running, bool) {
	switch p := phase.(type) {
	case Resident:
		return p.Running, true
	case Quiescing:
		return p.Running, true
	case Swapping:
		return p.Running, true
	case Inactive, WaitingActivation, ReadingOwner, ReadingNodeLease, RecoveringOwnerLog, WaitingOwnerLogRecovery,
		ReadingCapacity, WaitingCapacity, Acquiring, ReconcilingAcquire, Restoring, Starting, Publishing,
		EnsuringDurability, Cleaning, Dormant, HandingOff, Adopting, Remote, Fenced:
		return Running{}, false
	}
	panic("cells: unknown Phase")
}

func (t *Table) Quiesce(id core.CellId) bool {
	room, _ := t.Room(id)
	switch p := room.Phase.(type) {
	case Resident:
		return t.step(id, room, Quiescing{Running: p.Running})
	case Swapping:
		return t.step(id, room, Quiescing{Running: p.Running})
	case Inactive, WaitingActivation, ReadingOwner, ReadingNodeLease, RecoveringOwnerLog, WaitingOwnerLogRecovery,
		ReadingCapacity, WaitingCapacity, Acquiring, ReconcilingAcquire, Restoring, Starting, Publishing, Quiescing,
		EnsuringDurability, Cleaning, Dormant, HandingOff, Adopting, Remote, Fenced:
		return false
	}
	panic("cells: unknown Phase")
}

func (t *Table) PassOver(id core.CellId) bool {
	room, _ := t.Room(id)
	if _, ok := room.Phase.(Resident); !ok {
		return false
	}
	was := room.keys(id)
	room.PassedOver = true
	t.store(id, was, room)
	return true
}

func (t *Table) WaitToSwap(id core.CellId) bool {
	room, _ := t.Room(id)
	resident, ok := room.Phase.(Resident)
	if !ok {
		return false
	}
	return t.step(id, room, Swapping{Running: resident.Running})
}

func (t *Table) StopComes(id core.CellId) bool {
	room, _ := t.Room(id)
	now, ok := running(room.Phase)
	if !ok || now.Run.StopComes {
		return false
	}
	now.Run.StopComes = true
	return t.step(id, room, withRunning(room.Phase, now))
}

func (t *Table) CutForSwap(id core.CellId) bool {
	room, _ := t.Room(id)
	swapping, ok := room.Phase.(Swapping)
	if !ok || swapping.Cut {
		return false
	}
	swapping.Cut = true
	return t.step(id, room, swapping)
}

func (t *Table) StopForSwap(id core.CellId, op core.OpId) bool {
	room, _ := t.Room(id)
	swapping, ok := room.Phase.(Swapping)
	if !ok || room.keptHere() {
		return false
	}
	return t.step(id, room, Cleaning{Op: op, Run: swapping.Run, Stop: Swap{}})
}

func (r Room) keptHere() bool {
	_, firing := r.firing()
	return firing || r.live().Len() > 0
}

func (t *Table) BeginEviction(id core.CellId, op core.OpId, rebalance bool) bool {
	room, _ := t.Room(id)
	now, ok := stays(room.Phase)
	if !ok || room.keptHere() {
		return false
	}
	return t.step(id, room, EnsuringDurability{Op: op, Running: now, Eviction: Eviction{Rebalance: rebalance}})
}

func (t *Table) TellWhenEvicted(op core.OpId, request core.RequestId) bool {
	id, room := t.asked(op)
	evicted, ok := eviction(room.Phase)
	if !ok {
		return false
	}
	at, known := slices.BinarySearch(evicted.Notify, request)
	if known {
		return true
	}
	notify := make([]core.RequestId, 0, len(evicted.Notify)+1)
	notify = append(append(append(notify, evicted.Notify[:at]...), request), evicted.Notify[at:]...)
	evicted.Notify = notify
	return t.step(id, room, withEviction(room.Phase, evicted))
}

func withEviction(phase Phase, now Eviction) Phase {
	if ensuring, ok := phase.(EnsuringDurability); ok {
		ensuring.Eviction = now
		return ensuring
	}
	cleaning, _ := phase.(Cleaning)
	cleaning.Stop = Evict{Eviction: now}
	return cleaning
}

func (t *Table) StayAfterAll(id core.CellId) (Eviction, bool) {
	room, _ := t.Room(id)
	ensuring, ok := room.Phase.(EnsuringDurability)
	if !ok {
		return Eviction{}, false
	}
	return ensuring.Eviction, t.step(id, room, Resident{Running: ensuring.Running})
}

func (t *Table) EvictionRefused(op core.OpId, nowMonoMs uint64) (Eviction, bool) {
	id, room := t.asked(op)
	ensuring, ok := room.Phase.(EnsuringDurability)
	if !ok {
		return Eviction{}, false
	}
	room.Use.RefusedMonoMs = option.Some(nowMonoMs)
	return ensuring.Eviction, t.step(id, room, Resident{Running: ensuring.Running})
}

func (t *Table) HadToStay(id core.CellId, nowMonoMs uint64) bool {
	room, known := t.Room(id)
	if !known {
		return false
	}
	room.Use.RefusedMonoMs = option.Some(nowMonoMs)
	t.set(id, room)
	return true
}

func (t *Table) EvictionProven(op, stop core.OpId) bool {
	id, room := t.asked(op)
	ensuring, ok := room.Phase.(EnsuringDurability)
	if !ok {
		return false
	}
	return t.step(id, room, Cleaning{Op: stop, Run: ensuring.Run, Stop: Evict{Eviction: ensuring.Eviction}})
}

func (t *Table) Reset(id core.CellId, op core.OpId) bool {
	room, _ := t.Room(id)
	now, ok := stays(room.Phase)
	if !ok {
		return false
	}
	if firing, runs := room.firing(); runs {
		room.Alarm = firing.Was
	}
	return t.step(id, room, Cleaning{Op: op, Run: now.Run, Stop: Reset{}})
}

func (t *Table) Stopped(op core.OpId) (Cleaning, bool) {
	id, room := t.asked(op)
	cleaning, ok := room.Phase.(Cleaning)
	if !ok {
		return Cleaning{}, false
	}
	switch cleaning.Stop.(type) {
	case Evict, CleanUp:
		return cleaning, t.step(id, room, Dormant{Epoch: cleaning.Run.Epoch})
	case Reset:
		return cleaning, t.end(id, room)
	case Swap:
		return cleaning, false
	}
	panic("cells: unknown Stop")
}

func (t *Table) StartAgain(op, start core.OpId) bool {
	id, room := t.asked(op)
	cleaning, ok := room.Phase.(Cleaning)
	if !ok {
		return false
	}
	switch cleaning.Stop.(type) {
	case Swap:
		return t.step(id, room, Starting{Op: start, Epoch: cleaning.Run.Epoch, Via: InPlace{}})
	case Evict, CleanUp, Reset:
		return false
	}
	panic("cells: unknown Stop")
}

func (t *Table) CleanUpInstead(op, stop core.OpId) bool {
	id, room := t.asked(op)
	cleaning, ok := room.Phase.(Cleaning)
	if !ok {
		return false
	}
	switch cleaning.Stop.(type) {
	case Swap:
		run := cleaning.Run
		run.Heap = option.None[core.HeapId]()
		return t.step(id, room, Cleaning{Op: stop, Run: run, Stop: CleanUp{}})
	case Evict, CleanUp, Reset:
		return false
	}
	panic("cells: unknown Stop")
}

func (t *Table) EvictionStopFailed(op, start core.OpId, nowMonoMs uint64) (Eviction, bool) {
	id, room := t.asked(op)
	cleaning, ok := room.Phase.(Cleaning)
	evicted, leaving := eviction(room.Phase)
	if !ok || !leaving {
		return Eviction{}, false
	}
	room.Use.RefusedMonoMs = option.Some(nowMonoMs)
	return evicted, t.step(id, room, Starting{Op: start, Epoch: cleaning.Run.Epoch, Via: InPlace{}})
}

func (t *Table) Lost(id core.CellId) (was Phase, ok bool) {
	room, _ := t.Room(id)
	switch room.Phase.(type) {
	case Starting, Publishing, Resident, Quiescing, Swapping, EnsuringDurability, Cleaning:
		return room.Phase, t.end(id, room)
	case Inactive, WaitingActivation, ReadingOwner, ReadingNodeLease, RecoveringOwnerLog, WaitingOwnerLogRecovery,
		ReadingCapacity, WaitingCapacity, Acquiring, ReconcilingAcquire, Restoring, Dormant, HandingOff, Adopting,
		Remote, Fenced:
		return room.Phase, false
	}
	panic("cells: unknown Phase")
}

func (t *Table) end(id core.CellId, room Room) bool {
	room.Alarm = NoAlarm{}
	room.Called = false
	return t.step(id, room, Inactive{LostHere: true})
}

func (t *Table) Fence(id core.CellId) (was Phase, ok bool) {
	room, known := t.Room(id)
	if !known {
		return room.Phase, false
	}
	was = room.Phase
	room.Release = room.ReleaseOp()
	room.Alarm = NoAlarm{}
	room.Called = false
	room.Asleep = AsleepSockets{}
	return was, t.step(id, room, Fenced{})
}
