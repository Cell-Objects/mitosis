package cells

import (
	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
	"github.com/Cell-Objects/mitosis-go/go/internal/services/wake"
)

type Alarm interface{ isAlarm() }

type (
	NoAlarm struct{}
	Armed   struct {
		AtMs    int64
		Timer   uint64
		Covered bool
	}
	Firing struct {
		Op     core.OpId
		Was    Armed
		Staged option.Opt[Staged]
	}
)

func (NoAlarm) isAlarm() {}
func (Armed) isAlarm()   {}
func (Firing) isAlarm()  {}

type Staged struct {
	Alarm   wake.AlarmSnapshot
	Covered bool
}

func (t *Table) Arm(id core.CellId, alarm Armed) bool {
	return t.setAlarm(id, alarm)
}

func (t *Table) Disarm(id core.CellId) bool {
	return t.setAlarm(id, NoAlarm{})
}

func (t *Table) setAlarm(id core.CellId, alarm Alarm) bool {
	room, known := t.Room(id)
	if _, fires := room.firing(); fires || !known {
		return false
	}
	if _, fenced := room.Phase.(Fenced); fenced {
		return false
	}
	room.Alarm = alarm
	t.set(id, room)
	return true
}

func (t *Table) Fire(id core.CellId, op core.OpId) bool {
	room, _ := t.Room(id)
	armed, ok := room.Alarm.(Armed)
	if on, now := room.OnAlarm().(RunsNow); !ok || !now || on.Leaving {
		return false
	}
	room.Alarm = Firing{Op: op, Was: armed}
	room.Called = false
	t.set(id, room)
	return true
}

func (t *Table) Stage(id core.CellId, next Staged) bool {
	room, _ := t.Room(id)
	firing, ok := room.firing()
	if !ok {
		return false
	}
	firing.Staged = option.Some(next)
	room.Alarm = firing
	t.set(id, room)
	return true
}

func (t *Table) Cover(id core.CellId) bool {
	room, _ := t.Room(id)
	switch alarm := room.Alarm.(type) {
	case NoAlarm:
		return false
	case Armed:
		alarm.Covered = true
		room.Alarm = alarm
	case Firing:
		alarm.Was.Covered = true
		room.Alarm = alarm
	}
	t.set(id, room)
	return true
}

func (t *Table) AlarmEnded(op core.OpId, next option.Opt[Armed]) bool {
	id, room, ok := t.firedBy(op)
	if !ok {
		return false
	}
	room.Alarm = NoAlarm{}
	if armed, some := next.Get(); some {
		room.Alarm = armed
	}
	t.set(id, room)
	return true
}

func (t *Table) AlarmFailed(op core.OpId) (Armed, bool) {
	id, room, ok := t.firedBy(op)
	if !ok {
		return Armed{}, false
	}
	firing, _ := room.firing()
	room.Alarm = firing.Was
	t.set(id, room)
	return firing.Was, true
}

func (t *Table) firedBy(op core.OpId) (core.CellId, Room, bool) {
	id, room, _ := t.WaitsFor(op)
	firing, fires := room.firing()
	if !fires || firing.Op != op {
		return "", newRoom(), false
	}
	return id, room, true
}

func (r Room) Believes(report wake.AlarmSnapshot) bool {
	if !r.reportsAlarm() {
		return false
	}
	source, saved := report.Source()
	known, some := r.AlarmSource.Get()
	return !saved || r.Owned() == option.Some(source.ID.Epoch) && (!some || known.Compare(source.ID) <= 0)
}

func (r Room) reportsAlarm() bool {
	switch p := r.Phase.(type) {
	case Starting, Publishing, Resident, Quiescing, Swapping, EnsuringDurability:
		return true
	case Cleaning:
		switch p.Stop.(type) {
		case Evict, Swap:
			return true
		case CleanUp, Reset:
			return false
		}
		panic("cells: unknown Stop")
	case Inactive, WaitingActivation, ReadingOwner, ReadingNodeLease, RecoveringOwnerLog, WaitingOwnerLogRecovery,
		ReadingCapacity, WaitingCapacity, Acquiring, ReconcilingAcquire, Restoring, Dormant, HandingOff, Adopting, Remote,
		Fenced:
		return false
	}
	panic("cells: unknown Phase")
}

func (r Room) HasAlarm(report wake.AlarmSnapshot) bool {
	at, some := report.AtMs()
	source, saved := report.Source()
	known, seen := r.AlarmSource.Get()
	return some && r.AlarmAtMs() == option.Some(at) && saved == seen && (!saved || source.ID == known)
}

func (t *Table) SawAlarm(id core.CellId, source wake.PublicationId) bool {
	room, known := t.Room(id)
	if !known {
		return false
	}
	room.AlarmSource = option.Some(source)
	t.set(id, room)
	return true
}

func (t *Table) Call(id core.CellId) bool {
	room, _ := t.Room(id)
	if _, fenced := room.Phase.(Fenced); fenced {
		return false
	}
	room.Called = true
	t.set(id, room)
	return true
}

func (t *Table) Uncall(id core.CellId) bool {
	room, known := t.Room(id)
	if !known {
		return false
	}
	room.Called = false
	t.set(id, room)
	return true
}
