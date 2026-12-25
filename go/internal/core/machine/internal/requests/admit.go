package requests

import (
	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
)

type Admission interface{ admission() }

type (
	Admitted struct{}

	NumberInUse struct{ By Request }
)

func (Admitted) admission()    {}
func (NumberInUse) admission() {}

func (t *Table) Admit(id core.RequestId, room core.CellId, want Want) Admission {
	if holder, taken := t.records[id]; taken {
		return NumberInUse{By: holder}
	}
	t.write(id, option.Some(Request{Room: room, Stage: Waiting{For: want}}))
	return Admitted{}
}

type Loan interface{ loan() }

type (
	Lent struct{ Effect core.EffectCompleteWorker }

	LoanRefused struct{ By Request }
)

func (Lent) loan()        {}
func (LoanRefused) loan() {}

func (t *Table) Lend(id core.RequestId, room core.CellId, epoch core.Epoch) Loan {
	switch admission := t.Admit(id, room, AnyPlace).(type) {
	case NumberInUse:
		return LoanRefused(admission)
	case Admitted:
	}
	t.write(id, option.Some(Request{Room: room, Stage: Running{As: Ordinary}}))
	return Lent{Effect: core.EffectCompleteWorker{
		Request: id, Route: option.Some(core.WorkerRoute{Cell: room, Epoch: epoch}),
	}}
}
