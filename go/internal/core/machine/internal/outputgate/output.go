package outputgate

import (
	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
)

type Output struct {
	Request core.RequestId
	Channel core.Channel
	Shows   Shows
	Sampled option.Opt[core.Epoch]
}

type Shows interface{ isShows() }

type (
	OwnSave  struct{ Position uint64 }
	SeenSave struct{ Position uint64 }
	NoSave   struct{}
)

func (OwnSave) isShows()  {}
func (SeenSave) isShows() {}
func (NoSave) isShows()   {}

func ShowsOf(position, observed option.Opt[uint64]) Shows {
	if position, ok := position.Get(); ok {
		return OwnSave{Position: position}
	}
	if observed, ok := observed.Get(); ok {
		return SeenSave{Position: observed}
	}
	return NoSave{}
}

type Standing interface{ isStanding() }

type (
	NotRunning struct{}
	Leaving    struct {
		Room  core.CellId
		Epoch core.Epoch
	}
	Serving struct {
		Room  core.CellId
		Epoch core.Epoch
	}
)

func (NotRunning) isStanding() {}
func (Leaving) isStanding()    {}
func (Serving) isStanding()    {}

func (g *Gate) Output(op core.OpId, out Output, standing Standing, lease Lease) []Step {
	mine := answer{request: out.Request, channel: out.Channel}
	if lease != LeaseHeld {
		return []Step{refuse(mine, core.RequestErrorNodeFenced)}
	}
	unproven := []Step{refuse(mine, core.RequestErrorDurabilityUnproven)}
	switch at := standing.(type) {
	case NotRunning:
		return unproven
	case Leaving:
		if _, sampled := out.Sampled.Get(); sampled || g.holds(mine) || out.Shows != (NoSave{}) {
			return unproven
		}
		r, steps := g.at(at.Room, at.Epoch)
		return append(steps, g.follow(r, mine, lease)...)
	case Serving:
		if sampled, ok := out.Sampled.Get(); ok && sampled != at.Epoch {
			return unproven
		}
		if g.holds(mine) {
			return unproven
		}
		r, steps := g.at(at.Room, at.Epoch)
		return append(steps, g.hold(op, r, mine, out.Shows, lease)...)
	}
	return unproven
}

func (g *Gate) hold(op core.OpId, r *room, a answer, shows Shows, lease Lease) []Step {
	var position uint64
	switch shows := shows.(type) {
	case NoSave:
		return g.follow(r, a, lease)
	case SeenSave:
		if known, ok := r.proven.Get(); ok && known.covers(r.save(shows.Position)) {
			return g.follow(r, a, lease)
		}
		if barrier, ok := r.newest(shows.Position); ok {
			g.queue(r, barrier, a)
			return nil
		}
		position = shows.Position
	case OwnSave:
		position = shows.Position
	}
	return g.wait(op, r, position, a)
}

func (g *Gate) follow(r *room, a answer, lease Lease) []Step {
	if release, ok := letOutOf(r, a, lease); ok {
		return []Step{release}
	}
	newest, _ := r.newest(0)
	g.queue(r, newest, a)
	return nil
}

func (g *Gate) wait(op core.OpId, r *room, position uint64, who opener) []Step {
	g.open(r, op, barrier{question: ask(position), opener: who})
	return []Step{AskStored{Op: op, Room: r.id, Epoch: r.epoch, Position: position}}
}
