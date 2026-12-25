package requests

import (
	"errors"
	"fmt"
	"slices"

	"github.com/Cell-Objects/mitosis-go/go/internal/core"
)

func (t *Table) CheckDerived() error {
	type rebuilt struct {
		waiting, inside       []core.RequestId
		ownerOnly, gatePasses int
	}
	rooms := map[core.CellId]*rebuilt{}
	for id, request := range t.records {
		if rooms[request.Room] == nil {
			rooms[request.Room] = &rebuilt{}
		}
		room := rooms[request.Room]
		switch request.Stage {
		case Waiting{For: OwnerOnly}:
			room.ownerOnly++
		case Running{As: GatePass}, Finished{As: GatePass}:
			room.gatePasses++
		default:
		}
		if _, inside := t.RoomInside(id); inside {
			room.inside = append(room.inside, id)
		} else {
			room.waiting = append(room.waiting, id)
		}
	}

	var wrong []error
	for id, want := range rooms {
		slices.Sort(want.waiting)
		slices.Sort(want.inside)
		kept := t.rooms[id]
		if kept == nil {
			wrong = append(wrong, fmt.Errorf("room %q has requests and no lists", id))
			continue
		}
		if got := kept.waiting.Keys(); !slices.Equal(got, want.waiting) {
			wrong = append(wrong, fmt.Errorf("room %q: %v wait, the list says %v", id, want.waiting, got))
		}
		if got := kept.inside.Keys(); !slices.Equal(got, want.inside) {
			wrong = append(wrong, fmt.Errorf("room %q: %v are inside, the list says %v", id, want.inside, got))
		}
		if kept.ownerOnly != want.ownerOnly {
			wrong = append(wrong, fmt.Errorf("room %q: %d want only an owner, the count says %d", id, want.ownerOnly, kept.ownerOnly))
		}
		if kept.gatePasses != want.gatePasses {
			wrong = append(wrong, fmt.Errorf("room %q: %d gate passes, the count says %d", id, want.gatePasses, kept.gatePasses))
		}
	}
	for id := range t.rooms {
		if rooms[id] == nil {
			wrong = append(wrong, fmt.Errorf("room %q has lists and no requests", id))
		}
	}
	return errors.Join(wrong...)
}

func (t *Table) CheckHeldBack(gateHolds func(core.RequestId) bool) error {
	var wrong []error
	for id, request := range t.records {
		switch request.Stage.(type) {
		case Finished:
			if !gateHolds(id) {
				wrong = append(wrong, fmt.Errorf("request %d has finished in room %q, and the gate holds nothing of it", id, request.Room))
			}
		case Waiting, Running:
		}
	}
	return errors.Join(wrong...)
}
