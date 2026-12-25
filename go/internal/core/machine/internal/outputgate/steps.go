package outputgate

import (
	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
	"github.com/Cell-Objects/mitosis-go/go/internal/services/wake"
)

type Step interface{ isStep() }

type (
	AskStored struct {
		Op       core.OpId
		Room     core.CellId
		Epoch    core.Epoch
		Position uint64
	}
	AskOwner struct {
		Op    core.OpId
		Room  core.CellId
		Epoch core.Epoch
	}
	Release struct {
		answer answer
		result option.Result[option.Unit, core.RequestError]
		last   bool
	}
	AlarmDone struct {
		Run     core.OpId
		Room    core.CellId
		Epoch   core.Epoch
		Alarm   wake.AlarmSnapshot
		Covered bool
	}
	AlarmFailed struct {
		Run   core.OpId
		Room  core.CellId
		Epoch core.Epoch
	}
	SavesProven struct {
		Room     core.CellId
		Epoch    core.Epoch
		Position uint64
	}
	Reset struct {
		Room  core.CellId
		Epoch core.Epoch
	}
)

func (AskStored) isStep()   {}
func (AskOwner) isStep()    {}
func (Release) isStep()     {}
func (AlarmDone) isStep()   {}
func (AlarmFailed) isStep() {}
func (SavesProven) isStep() {}
func (Reset) isStep()       {}

func (r Release) Effect() core.EffectRelease {
	return core.EffectRelease{Request: r.answer.request, Channel: r.answer.channel, Result: r.result}
}

func (r Release) Last() (core.RequestId, bool) { return r.answer.request, r.last }
