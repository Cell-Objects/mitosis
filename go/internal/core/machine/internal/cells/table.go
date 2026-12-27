package cells

import (
	"iter"

	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/ordered"
)

type Table struct {
	node     core.NodeId
	rooms    ordered.OrderedMap[core.CellId, *Room]
	lists    lists
	arrivals uint64
}

func New(node core.NodeId) *Table { return &Table{node: node} }

func (t *Table) Clone() *Table {
	return &Table{
		node: t.node,
		rooms: t.rooms.Clone(func(room *Room) *Room {
			copied := room.clone()
			return &copied
		}),
		lists:    t.lists.clone(),
		arrivals: t.arrivals,
	}
}

func (t *Table) Len() int { return t.rooms.Len() }

func (t *Table) Room(id core.CellId) (room Room, known bool) {
	held, ok := t.rooms.Get(id)
	if !ok {
		return newRoom(), false
	}
	return *held, true
}

func (t *Table) All() iter.Seq2[core.CellId, Room] {
	return func(yield func(core.CellId, Room) bool) {
		for _, id := range t.rooms.Keys() {
			if room, _ := t.Room(id); !yield(id, room) {
				return
			}
		}
	}
}

func (t *Table) WaitsFor(op core.OpId) (id core.CellId, room Room, waits bool) {
	id, waits = t.lists.ops.Get(op)
	room, _ = t.Room(id)
	return id, room, waits
}

func (t *Table) asked(op core.OpId) (core.CellId, Room) {
	id, room, waits := t.WaitsFor(op)
	if !waits || phaseOp(room.Phase) != option.Some(op) {
		return "", newRoom()
	}
	return id, room
}

func (t *Table) set(id core.CellId, now Room) {
	var was keys
	if room, known := t.rooms.Get(id); known {
		was = room.keys(id)
	}
	t.write(id, was, now)
}

func (t *Table) write(id core.CellId, was keys, now Room) {
	now.PassedOver = false
	t.store(id, was, now)
}

func (t *Table) store(id core.CellId, was keys, now Room) {
	if room, known := t.rooms.Get(id); known {
		*room = now
	} else {
		stored := now
		t.rooms.Set(id, &stored)
	}
	t.lists.change(id, was, now.keys(id))
}

func (t *Table) step(id core.CellId, room Room, next Phase) bool {
	room.Phase = next
	t.set(id, room)
	return true
}

func (t *Table) nextArrival() uint64 {
	t.arrivals++
	return t.arrivals
}
