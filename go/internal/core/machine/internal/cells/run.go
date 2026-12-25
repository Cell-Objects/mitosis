package cells

import (
	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
)

func (t *Table) RestoreFailed(op core.OpId) bool {
	id, room := t.asked(op)
	restoring, ok := room.Phase.(Restoring)
	if !ok {
		return false
	}
	return t.step(id, room, Dormant{Epoch: restoring.Spec.Epoch, OwesRestore: true})
}

func (t *Table) Restored(op, start core.OpId) bool {
	id, room := t.asked(op)
	restoring, ok := room.Phase.(Restoring)
	if !ok {
		return false
	}
	return t.step(id, room, Starting{
		Op: start, Epoch: restoring.Spec.Epoch, Via: Cold{Resume: restoring.Spec.ResumeLocal},
	})
}

func (t *Table) StartTimedOut(op core.OpId) bool {
	id, room := t.asked(op)
	starting, ok := room.Phase.(Starting)
	if !ok {
		return false
	}
	starting.TimedOut = true
	return t.step(id, room, starting)
}

func (t *Table) StartFailed(op core.OpId) bool {
	id, room := t.asked(op)
	starting, ok := room.Phase.(Starting)
	if !ok {
		return false
	}
	return t.step(id, room, Dormant{Epoch: starting.Epoch})
}

func (t *Table) Started(op, publish core.OpId, heap option.Opt[core.HeapId], version uint64) bool {
	id, room := t.asked(op)
	starting, ok := room.Phase.(Starting)
	if !ok {
		return false
	}
	return t.step(id, room, Publishing{
		Op: publish, Run: Run{Epoch: starting.Epoch, Heap: heap, Version: version}, Via: starting.Via,
	})
}

func (t *Table) PublishFailed(op, stop core.OpId) bool {
	id, room := t.asked(op)
	publishing, ok := room.Phase.(Publishing)
	if !ok {
		return false
	}
	return t.step(id, room, Cleaning{Op: stop, Run: publishing.Run, Stop: CleanUp{Cold: isCold(publishing.Via)}})
}

func (t *Table) Published(op core.OpId) bool {
	id, room := t.asked(op)
	publishing, ok := room.Phase.(Publishing)
	if !ok {
		return false
	}
	return t.step(id, room, Resident{Running: Running{Run: publishing.Run}})
}

func (t *Table) Answers(id core.CellId, request core.RequestId, nowMonoMs uint64) bool {
	room, _ := t.Room(id)
	if _, ok := running(room.Phase); !ok {
		return false
	}
	room.Use.LastMonoMs = nowMonoMs
	room.Use.LastRequest = max(room.Use.LastRequest, request)
	room.Use.Requests++
	t.set(id, room)
	return true
}

func (t *Table) Answered(id core.CellId, request core.RequestId, nowMonoMs uint64) bool {
	room, known := t.Room(id)
	if !known {
		return false
	}
	room.Use.LastMonoMs = nowMonoMs
	room.Use.LastRequest = max(room.Use.LastRequest, request)
	t.set(id, room)
	return true
}

func (t *Table) Saved(id core.CellId, epoch core.Epoch, position uint64) bool {
	room, _ := t.Room(id)
	now, ok := running(room.Phase)
	if !ok || now.Run.Epoch != epoch {
		return false
	}
	saves := now.Saves.UnwrapOr(Saves{})
	saves.Position = max(saves.Position, position)
	now.Saves = option.Some(saves)
	return t.step(id, room, withRunning(room.Phase, now))
}

func (t *Table) ForgetSaves(id core.CellId, position uint64) bool {
	room, _ := t.Room(id)
	now, _ := running(room.Phase)
	saves, some := now.Saves.Get()
	if _, leaving := room.Phase.(EnsuringDurability); leaving || !some || saves.Position > position {
		return false
	}
	now.Saves = option.None[Saves]()
	return t.step(id, room, withRunning(room.Phase, now))
}
