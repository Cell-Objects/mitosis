package requests

import (
	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
)

type Where interface{ where() }

type (
	Here struct{ As Work }

	Elsewhere struct{ Route core.RouteRemote }
)

func (Here) where()      {}
func (Elsewhere) where() {}

type Completion interface{ completion() }

type (
	Answered struct{ Effect core.EffectComplete }

	AnsweredBefore struct{ Request Request }

	NobodyThere struct{}
)

func (Answered) completion()       {}
func (AnsweredBefore) completion() {}
func (NobodyThere) completion()    {}

func (t *Table) Complete(id core.RequestId, where Where) Completion {
	switch where := where.(type) {
	case Here:
		return t.answer(id, option.Some(where.As), option.Ok[core.RequestError](core.Route(core.RouteLocal{})))
	case Elsewhere:
		return t.answer(id, option.None[Work](), option.Ok[core.RequestError](core.Route(where.Route)))
	}
	panic("requests: unknown place")
}

func (t *Table) Refuse(id core.RequestId, why core.RequestError) Completion {
	return t.answer(id, option.None[Work](), option.Err[core.Route](why))
}

func (t *Table) answer(id core.RequestId, goesOn option.Opt[Work], result option.Result[core.Route, core.RequestError]) Completion {
	request, there := t.records[id]
	if !there {
		return NobodyThere{}
	}
	switch request.Stage.(type) {
	case Waiting:
	case Running, Finished:
		return AnsweredBefore{Request: request}
	}
	if work, ok := goesOn.Get(); ok {
		t.write(id, option.Some(Request{Room: request.Room, Stage: Running{As: work}}))
	} else {
		t.write(id, option.None[Request]())
	}
	return Answered{Effect: core.EffectComplete{Request: id, Result: result}}
}

func (t *Table) CompleteAll(room core.CellId, where Where) []core.EffectComplete {
	return each(t.Waiting(room), func(id core.RequestId) Completion { return t.Complete(id, where) })
}

func (t *Table) RefuseAll(room core.CellId, why core.RequestError) []core.EffectComplete {
	return each(t.Waiting(room), func(id core.RequestId) Completion { return t.Refuse(id, why) })
}

func (t *Table) RefuseSentHere(room core.CellId, why core.RequestError) []core.EffectComplete {
	var sent []core.RequestId
	for _, id := range t.Waiting(room) {
		if t.records[id].Stage != Stage(Waiting{For: AnyPlace}) {
			sent = append(sent, id)
		}
	}
	return each(sent, func(id core.RequestId) Completion { return t.Refuse(id, why) })
}

func each(ids []core.RequestId, answer func(core.RequestId) Completion) []core.EffectComplete {
	var effects []core.EffectComplete
	for _, id := range ids {
		switch done := answer(id).(type) {
		case Answered:
			effects = append(effects, done.Effect)
		case AnsweredBefore, NobodyThere:
		}
	}
	return effects
}
