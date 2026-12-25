package outputgate

import (
	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/ordered"
	"github.com/Cell-Objects/mitosis-go/go/internal/services/wake"
)

type Gate struct {
	rooms map[core.CellId]*room
	lists lists
}

func New() *Gate {
	return &Gate{rooms: map[core.CellId]*room{}, lists: newLists()}
}

type room struct {
	id     core.CellId
	epoch  core.Epoch
	proven option.Opt[proof]
	saving option.Opt[saving]
	waits  ordered.OrderedMap[core.OpId, barrier]
}

type barrier struct {
	question question
	opener   opener
	behind   []answer
}

type saving struct {
	op       core.OpId
	question question
}

type answer struct {
	request core.RequestId
	channel core.Channel
}

type opener interface{ isOpener() }

type alarmEnd struct {
	run     core.OpId
	alarm   wake.AlarmSnapshot
	covered bool
}

func (answer) isOpener()   {}
func (alarmEnd) isOpener() {}

func (b barrier) answers() []answer {
	switch opener := b.opener.(type) {
	case answer:
		return append([]answer{opener}, b.behind...)
	case alarmEnd:
	}
	return b.behind
}

func (r *room) save(position uint64) save {
	return save{room: r.id, epoch: r.epoch, position: position}
}

func (r *room) newest(position uint64) (core.OpId, bool) {
	for op, b := range r.waits.Backward() {
		if b.question.position >= position {
			return op, true
		}
	}
	return 0, false
}

func (r *room) empty() bool {
	return r.waits.Len() == 0 && r.proven.IsNone() && r.saving.IsNone()
}

func (g *Gate) at(id core.CellId, epoch core.Epoch) (*room, []Step) {
	r, ok := g.rooms[id]
	if ok && r.epoch == epoch {
		return r, nil
	}
	return &room{id: id, epoch: epoch}, g.End(id, RuntimeOver)
}

func (g *Gate) open(r *room, op core.OpId, b barrier) {
	r.waits.Set(op, b)
	g.rooms[r.id] = r
	g.lists.add(r.id, op, b)
}

func (g *Gate) queue(r *room, op core.OpId, a answer) {
	b, _ := r.waits.Get(op)
	b.behind = append(b.behind, a)
	r.waits.Set(op, b)
	g.lists.addAnswer(op, a)
}

func (g *Gate) take(r *room, op core.OpId) barrier {
	b, _ := r.waits.Delete(op)
	g.lists.remove(op, b)
	g.tidy(r)
	return b
}

func (g *Gate) startSaving(r *room, s saving) {
	r.saving = option.Some(s)
	g.rooms[r.id] = r
	g.lists.room.Set(s.op, r.id)
}

func (g *Gate) endSaving(r *room) {
	if s, ok := r.saving.Get(); ok {
		g.lists.room.Delete(s.op)
	}
	r.saving = option.None[saving]()
	g.tidy(r)
}

func (g *Gate) prove(r *room, p proof) {
	if known, ok := r.proven.Get(); ok && known.covers(p.of) {
		return
	}
	r.proven = option.Some(p)
	g.rooms[r.id] = r
}

func (g *Gate) forgetProven(r *room) {
	r.proven = option.None[proof]()
	g.tidy(r)
}

func (g *Gate) tidy(r *room) {
	if r.empty() {
		delete(g.rooms, r.id)
	}
}

func (g *Gate) Clone() *Gate {
	copied := New()
	for id, r := range g.rooms {
		twin := *r
		twin.waits = r.waits.Clone(func(b barrier) barrier {
			b.behind = append([]answer(nil), b.behind...)
			return b
		})
		copied.rooms[id] = &twin
	}
	copied.lists = g.lists.clone()
	return copied
}
