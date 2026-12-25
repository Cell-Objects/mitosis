package outputgate

import (
	"iter"

	"github.com/Cell-Objects/mitosis-go/go/internal/core"
)

func (g *Gate) Held() iter.Seq2[core.RequestId, core.CellId] {
	return func(yield func(core.RequestId, core.CellId) bool) {
		for id, r := range g.rooms {
			for _, b := range r.waits.Range() {
				for _, a := range b.answers() {
					if !yield(a.request, id) {
						return
					}
				}
			}
		}
	}
}

func (g *Gate) Rooms() iter.Seq2[core.CellId, core.Epoch] {
	return func(yield func(core.CellId, core.Epoch) bool) {
		for id, r := range g.rooms {
			if !yield(id, r.epoch) {
				return
			}
		}
	}
}

func (g *Gate) ProvesSaves(id core.CellId) bool {
	r, ok := g.rooms[id]
	return ok && r.saving.IsSome()
}
