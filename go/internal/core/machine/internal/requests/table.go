package requests

import (
	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/ordered"
)

type Table struct {
	records map[core.RequestId]Request
	rooms   map[core.CellId]*lists
}

func New() *Table {
	return &Table{records: map[core.RequestId]Request{}, rooms: map[core.CellId]*lists{}}
}

type lists struct {
	waiting    ordered.OrderedSet[core.RequestId]
	inside     ordered.OrderedSet[core.RequestId]
	ownerOnly  int
	gatePasses int
}

func place(stage Stage) (waits, ownerOnly, gatePass bool) {
	switch stage := stage.(type) {
	case Waiting:
		return true, stage.For == OwnerOnly, false
	case Running:
		return false, false, stage.As == GatePass
	case Finished:
		return false, false, stage.As == GatePass
	}
	panic("requests: unknown stage")
}

func (t *Table) write(id core.RequestId, next option.Opt[Request]) {
	old, had := t.records[id]
	if had {
		t.rooms[old.Room].take(id, old.Stage)
	}
	if request, stays := next.Get(); stays {
		t.records[id] = request
		if t.rooms[request.Room] == nil {
			t.rooms[request.Room] = &lists{}
		}
		t.rooms[request.Room].put(id, request.Stage)
	} else {
		delete(t.records, id)
	}
	if had && t.rooms[old.Room].empty() {
		delete(t.rooms, old.Room)
	}
}

func (l *lists) put(id core.RequestId, stage Stage) {
	waits, ownerOnly, gatePass := place(stage)
	if waits {
		l.waiting.Insert(id)
	} else {
		l.inside.Insert(id)
	}
	if ownerOnly {
		l.ownerOnly++
	}
	if gatePass {
		l.gatePasses++
	}
}

func (l *lists) take(id core.RequestId, stage Stage) {
	waits, ownerOnly, gatePass := place(stage)
	if waits {
		l.waiting.Delete(id)
	} else {
		l.inside.Delete(id)
	}
	if ownerOnly {
		l.ownerOnly--
	}
	if gatePass {
		l.gatePasses--
	}
}

func (l *lists) empty() bool { return l.waiting.Len() == 0 && l.inside.Len() == 0 }

func (t *Table) Clone() *Table {
	copied := New()
	for id, request := range t.records {
		copied.records[id] = request
	}
	for room, l := range t.rooms {
		copied.rooms[room] = &lists{
			waiting: l.waiting.Clone(), inside: l.inside.Clone(), ownerOnly: l.ownerOnly, gatePasses: l.gatePasses,
		}
	}
	return copied
}
