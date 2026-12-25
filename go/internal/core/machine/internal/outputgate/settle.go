package outputgate

import (
	"slices"

	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
)

func (g *Gate) Stored(op core.OpId, result option.Result[uint64, core.Failure], source core.ProofSource, lease Lease) []Step {
	return g.answered(op, lease, func(q question, about save) verdict { return q.storeSays(about, result, source) })
}

func (g *Gate) OwnerChecked(op core.OpId, result option.Result[option.Unit, core.Failure], lease Lease) []Step {
	return g.answered(op, lease, func(q question, _ save) verdict { return q.ownerSays(result) })
}

func (g *Gate) Expired(op core.OpId) []Step {
	return g.answered(op, LeaseOver, func(question, save) verdict { return unproven{} })
}

func (g *Gate) answered(op core.OpId, lease Lease, means func(question, save) verdict) []Step {
	id, ok := g.lists.room.Get(op)
	if !ok {
		return nil
	}
	r := g.rooms[id]
	if s, ok := r.saving.Get(); ok && s.op == op {
		return g.savesAnswered(r, s, means)
	}
	b, _ := r.waits.Get(op)
	about := r.save(b.question.position)
	switch v := means(b.question, about).(type) {
	case notAsked:
	case askOwner:
		b.question = v.next
		r.waits.Set(op, b)
		return []Step{AskOwner{Op: op, Room: r.id, Epoch: r.epoch}}
	case proven:
		g.prove(r, v.proof)
		g.take(r, op)
		return append(b.done(r), g.leave(b, func(a answer) Release { return letOut(a, about, v.proof, lease) })...)
	case unproven:
		return append(g.fail(r, op, core.RequestErrorDurabilityUnproven), Reset{Room: r.id, Epoch: r.epoch})
	}
	return nil
}

func (g *Gate) fail(r *room, op core.OpId, why core.RequestError) []Step {
	b := g.take(r, op)
	return append(b.failed(r), g.leave(b, func(a answer) Release { return refuse(a, why) })...)
}

func (g *Gate) leave(b barrier, let func(answer) Release) []Step {
	var steps []Step
	answers := b.answers()
	for i, a := range answers {
		release := let(a)
		saidBefore := slices.ContainsFunc(answers[:i], func(other answer) bool { return other.request == a.request })
		release.last = !saidBefore && !g.Holds(a.request)
		steps = append(steps, release)
	}
	return steps
}
