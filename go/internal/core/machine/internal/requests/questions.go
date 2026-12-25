package requests

import (
	"iter"
	"slices"

	"github.com/Cell-Objects/mitosis-go/go/internal/core"
)

func (t *Table) Get(id core.RequestId) (Request, bool) {
	request, there := t.records[id]
	return request, there
}

func (t *Table) Len() int { return len(t.records) }

func (t *Table) Waits(room core.CellId) bool {
	l := t.rooms[room]
	return l != nil && l.waiting.Len() != 0
}

func (t *Table) Waiting(room core.CellId) []core.RequestId {
	if l := t.rooms[room]; l != nil {
		return l.waiting.Keys()
	}
	return nil
}

func (t *Table) WaitingLen(room core.CellId) int {
	if l := t.rooms[room]; l != nil {
		return l.waiting.Len()
	}
	return 0
}

func (t *Table) WaitOnlyForOwner(room core.CellId) bool {
	l := t.rooms[room]
	return l != nil && l.ownerOnly != 0 && l.ownerOnly == l.waiting.Len()
}

func (t *Table) Busy(room core.CellId) bool {
	l := t.rooms[room]
	return l != nil && l.inside.Len() != 0
}

func (t *Table) BusyRooms() iter.Seq[core.CellId] {
	return func(yield func(core.CellId) bool) {
		for room := range t.rooms {
			if t.Busy(room) && !yield(room) {
				return
			}
		}
	}
}

func (t *Table) Inside(room core.CellId) []core.RequestId {
	if l := t.rooms[room]; l != nil {
		return l.inside.Keys()
	}
	return nil
}

func (t *Table) RoomInside(id core.RequestId) (core.CellId, bool) {
	request, there := t.records[id]
	if !there {
		return "", false
	}
	switch request.Stage.(type) {
	case Waiting:
		return "", false
	case Running, Finished:
	}
	return request.Room, true
}

func (t *Table) HasOwnWork(room core.CellId) bool {
	l := t.rooms[room]
	return l != nil && l.inside.Len() > l.gatePasses
}

type Outlook uint8

const (
	NothingComes Outlook = iota
	OwnedHere
	AnswerComes
)

func (t *Table) Unanswered(rooms []core.CellId, outlook func(core.CellId) Outlook) []core.RequestId {
	var stranded []core.RequestId
	for _, room := range rooms {
		if !t.Waits(room) {
			continue
		}
		switch outlook(room) {
		case AnswerComes:
		case NothingComes:
			stranded = append(stranded, t.Waiting(room)...)
		case OwnedHere:
			for _, id := range t.Waiting(room) {
				if t.records[id].Stage != Stage(Waiting{For: OwnerOnly}) {
					stranded = append(stranded, id)
				}
			}
		}
	}
	return stranded
}

func (t *Table) WaitedFor() []core.CellId {
	var rooms []core.CellId
	for room := range t.rooms {
		if t.Waits(room) {
			rooms = append(rooms, room)
		}
	}
	slices.Sort(rooms)
	return rooms
}
