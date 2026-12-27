package actor

import (
	"errors"

	"github.com/Cell-Objects/mitosis-go/go/internal/core"
)

const workflowsAskedAtOnce = 100

func (a *Actor) letWorkflowsLeave() {
	for asked := 0; asked < workflowsAskedAtOnce && !a.workflows.Empty() && a.state.Evicting() < a.opts.Config.MaxEvictions; asked++ {
		if a.preserving || a.halted || a.state.Draining() {
			return
		}
		use, some := a.workflows.Next(a.monoMs())
		if !some {
			return
		}
		request := a.opts.IDs.NextRequest()
		a.pendingEvictions[request] = ReplyTo(func(result EvictResult) bool {
			if a.workflows.Forget(use) {
				if result.IsErr() && !errors.Is(result.Err, core.EvictErrorRefused{Refusal: core.EvictRefusalAlarmImminent}) {
					a.workflows.Note(use.Cell, a.monoMs())
				}
			}
			return true
		})
		a.drive(core.EventEvictRequested{Request: request, Cell: use.Cell, NowMonoMs: a.monoMs()})
	}
}
