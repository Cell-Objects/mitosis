package outputgate

import (
	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
)

func (g *Gate) ProveSaves(op core.OpId, id core.CellId, epoch core.Epoch, upTo uint64) []Step {
	r, steps := g.at(id, epoch)
	if r.saving.IsSome() {
		return steps
	}
	if known, ok := r.proven.Get(); ok && known.covers(r.save(upTo)) {
		return append(steps, SavesProven{Room: id, Epoch: epoch, Position: upTo})
	}
	g.startSaving(r, saving{op: op, question: ask(upTo)})
	return append(steps, AskStored{Op: op, Room: id, Epoch: epoch, Position: upTo})
}

func (g *Gate) savesAnswered(r *room, s saving, means func(question, save) verdict) []Step {
	about := r.save(s.question.position)
	switch v := means(s.question, about).(type) {
	case notAsked:
	case askOwner:
		s.question = v.next
		r.saving = option.Some(s)
		return []Step{AskOwner{Op: s.op, Room: r.id, Epoch: r.epoch}}
	case proven:
		g.prove(r, v.proof)
		g.endSaving(r)
		return []Step{SavesProven{Room: r.id, Epoch: r.epoch, Position: about.position}}
	case unproven:
		g.endSaving(r)
		return []Step{Reset{Room: r.id, Epoch: r.epoch}}
	}
	return nil
}
