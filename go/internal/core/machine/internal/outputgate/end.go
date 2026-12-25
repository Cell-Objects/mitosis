package outputgate

import "github.com/Cell-Objects/mitosis-go/go/internal/core"

type Why uint8

const (
	ProofFailed Why = iota
	RuntimeOver
)

func (g *Gate) End(id core.CellId, why Why) []Step {
	r, ok := g.rooms[id]
	if !ok {
		return nil
	}
	var steps []Step
	for _, op := range r.waits.Keys() {
		b := g.take(r, op)
		switch why {
		case ProofFailed:
			steps = append(steps, b.failed(r)...)
		case RuntimeOver:
		}
		steps = append(steps, g.leave(b, unprovenAnswer)...)
	}
	g.endSaving(r)
	g.forgetProven(r)
	return steps
}

func (g *Gate) Fence() []Step {
	var steps []Step
	for _, op := range g.lists.room.Keys() {
		id, _ := g.lists.room.Get(op)
		r := g.rooms[id]
		if !r.waits.Has(op) {
			continue
		}
		b := g.take(r, op)
		steps = append(steps, g.leave(b, func(a answer) Release { return refuse(a, core.RequestErrorNodeFenced) })...)
	}
	*g = *New()
	return steps
}

func (g *Gate) Cut(id core.CellId) []Step {
	r, ok := g.rooms[id]
	if !ok {
		return nil
	}
	var steps []Step
	for _, op := range r.waits.Keys() {
		b, _ := r.waits.Get(op)
		switch b.opener.(type) {
		case answer:
			g.take(r, op)
			steps = append(steps, g.leave(b, unprovenAnswer)...)
		case alarmEnd:
		}
	}
	return steps
}

func (g *Gate) EvictionCalledOff(id core.CellId) {
	if r, ok := g.rooms[id]; ok {
		g.forgetProven(r)
	}
}

func unprovenAnswer(a answer) Release { return refuse(a, core.RequestErrorDurabilityUnproven) }
