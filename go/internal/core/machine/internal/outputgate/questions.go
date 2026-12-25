package outputgate

import "github.com/Cell-Objects/mitosis-go/go/internal/core"

func (g *Gate) Holds(request core.RequestId) bool { return len(g.lists.held[request]) > 0 }

func (g *Gate) holds(a answer) bool {
	_, ok := g.lists.held[a.request][a.channel]
	return ok
}

func (g *Gate) Barriers(request core.RequestId) int {
	barriers := map[core.OpId]bool{}
	for _, op := range g.lists.held[request] {
		barriers[op] = true
	}
	return len(barriers)
}

func (g *Gate) Waits(id core.CellId) bool {
	r, ok := g.rooms[id]
	return ok && r.waits.Len() > 0
}

type Awaits uint8

const (
	Nothing Awaits = iota
	StoredAnswer
	OwnerAnswer
)

func (g *Gate) Awaits(op core.OpId) Awaits {
	id, ok := g.lists.room.Get(op)
	if !ok {
		return Nothing
	}
	r := g.rooms[id]
	b, _ := r.waits.Get(op)
	q := b.question
	if s, ok := r.saving.Get(); ok && s.op == op {
		q = s.question
	}
	switch q.at.(type) {
	case asksOwner:
		return OwnerAnswer
	case asksStore:
	}
	return StoredAnswer
}

func (g *Gate) Asked() []core.OpId { return g.lists.room.Keys() }
