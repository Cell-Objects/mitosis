package actor

import (
	"container/heap"

	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/arith"
)

type TimerSlot struct {
	kind core.DeadlineKind
	cell string
	id   uint64
}

func slotOf(timer core.Timer) TimerSlot { return slotOfDeadline(core.DeadlineOf(timer)) }

func slotOfDeadline(d core.Deadline) TimerSlot {
	switch d.Kind {
	case core.DeadlineLeaseRenew, core.DeadlineLeaseFence, core.DeadlineCellAlarm:
		return TimerSlot{kind: d.Kind, cell: d.Cell}
	case core.DeadlineOperation, core.DeadlineQueuedActivation, core.DeadlineOwnerLogRetry:
		return TimerSlot{kind: d.Kind, cell: d.Cell, id: d.ID}
	}
	panic("actor: unknown DeadlineKind")
}

type TimerArm struct {
	Slot     TimerSlot
	Ordinal  uint64
	Timer    core.Timer
	AtMonoMs uint64
}

type timerSlots struct {
	armed map[TimerSlot]armedTimer
	next  uint64
}

type armedTimer struct {
	ordinal uint64
	timer   core.Timer
}

func (t *timerSlots) arm(timer core.Timer, atMonoMs uint64) TimerArm {
	arm := TimerArm{Slot: slotOf(timer), Ordinal: t.next, Timer: timer, AtMonoMs: atMonoMs}
	t.next = arith.SatAddU64(t.next, 1)
	if t.armed == nil {
		t.armed = map[TimerSlot]armedTimer{}
	}
	t.armed[arm.Slot] = armedTimer{ordinal: arm.Ordinal, timer: timer}
	return arm
}

func (t *timerSlots) fire(arm TimerArm) bool {
	if current, ok := t.armed[arm.Slot]; !ok || current.ordinal != arm.Ordinal {
		return false
	}
	delete(t.armed, arm.Slot)
	return true
}

func (t *timerSlots) holds(deadline core.Deadline) bool {
	current, ok := t.armed[slotOfDeadline(deadline)]
	return ok && core.DeadlineOf(current.timer) == deadline
}

type TimerQueue struct {
	heap  timerHeap
	slots map[TimerSlot]*timerItem
}

type timerItem struct {
	arm   TimerArm
	index int
}

func (q *TimerQueue) Add(arm TimerArm) {
	if q.slots == nil {
		q.slots = map[TimerSlot]*timerItem{}
	}
	if old, ok := q.slots[arm.Slot]; ok {
		old.arm = arm
		heap.Fix(&q.heap, old.index)
		return
	}
	item := &timerItem{arm: arm}
	q.slots[arm.Slot] = item
	heap.Push(&q.heap, item)
}

func (q *TimerQueue) Next() (atMonoMs uint64, ok bool) {
	if len(q.heap) == 0 {
		return 0, false
	}
	return q.heap[0].arm.AtMonoMs, true
}

func (q *TimerQueue) PopDue(nowMonoMs uint64) (TimerArm, bool) {
	if len(q.heap) == 0 || q.heap[0].arm.AtMonoMs > nowMonoMs {
		return TimerArm{}, false
	}
	item := heap.Pop(&q.heap).(*timerItem)
	delete(q.slots, item.arm.Slot)
	return item.arm, true
}

func (q *TimerQueue) Len() int { return len(q.heap) }

type timerHeap []*timerItem

func (h timerHeap) Len() int { return len(h) }
func (h timerHeap) Less(i, j int) bool {
	a, b := h[i].arm, h[j].arm
	if a.AtMonoMs != b.AtMonoMs {
		return a.AtMonoMs < b.AtMonoMs
	}
	return a.Ordinal < b.Ordinal
}
func (h timerHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].index, h[j].index = i, j
}
func (h *timerHeap) Push(x any) {
	item := x.(*timerItem)
	item.index = len(*h)
	*h = append(*h, item)
}
func (h *timerHeap) Pop() any {
	old := *h
	item := old[len(old)-1]
	old[len(old)-1] = nil
	*h = old[:len(old)-1]
	return item
}
