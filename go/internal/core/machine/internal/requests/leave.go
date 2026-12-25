package requests

import (
	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
)

type Departure interface{ departure() }

type (
	Ended struct{ Room core.CellId }

	HeldBack struct{ Room core.CellId }

	GaveUp struct{ Room core.CellId }

	NothingEnded struct{}
)

func (Ended) departure()        {}
func (HeldBack) departure()     {}
func (GaveUp) departure()       {}
func (NothingEnded) departure() {}

func (t *Table) Finish(id core.RequestId, gateHolds bool) Departure {
	request, there := t.records[id]
	if !there {
		return NothingEnded{}
	}
	switch stage := request.Stage.(type) {
	case Waiting:
	case Running:
		return t.end(id, request.Room, stage.As, gateHolds)
	case Finished:
		return t.end(id, request.Room, stage.As, gateHolds)
	}
	return NothingEnded{}
}

func (t *Table) HeldAnswerLeft(id core.RequestId, gateHolds bool) Departure {
	request, there := t.records[id]
	if !there {
		return NothingEnded{}
	}
	switch stage := request.Stage.(type) {
	case Waiting, Running:
	case Finished:
		return t.end(id, request.Room, stage.As, gateHolds)
	}
	return NothingEnded{}
}

func (t *Table) Cancel(id core.RequestId, gateHolds bool) Departure {
	request, there := t.records[id]
	if !there {
		return NothingEnded{}
	}
	switch request.Stage.(type) {
	case Waiting:
		t.write(id, option.None[Request]())
		return GaveUp{Room: request.Room}
	case Running, Finished:
	}
	return t.Finish(id, gateHolds)
}

func (t *Table) end(id core.RequestId, room core.CellId, work Work, gateHolds bool) Departure {
	if gateHolds {
		t.write(id, option.Some(Request{Room: room, Stage: Finished{As: work}}))
		return HeldBack{Room: room}
	}
	t.write(id, option.None[Request]())
	return Ended{Room: room}
}

func (t *Table) RuntimeGone(room core.CellId) []core.RequestId {
	inside := t.Inside(room)
	for _, id := range inside {
		t.write(id, option.None[Request]())
	}
	return inside
}
