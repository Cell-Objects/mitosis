package machine

import (
	"iter"

	"github.com/Cell-Objects/mitosis-go/go/internal/core"
)

func (m *Machine) Deadlines() iter.Seq[core.Deadline] {
	return func(yield func(core.Deadline) bool) {
		for _, timer := range m.lease.Timers() {
			if !yield(core.DeadlineOf(timer)) {
				return
			}
		}
		mayAct, limited := m.NodeAuthoritative(), m.config.OperationDeadlineMs.IsSome()
		pass := func(deadline core.Deadline) bool {
			switch deadline.Kind {
			case core.DeadlineCellAlarm:
				return !mayAct || yield(deadline)
			case core.DeadlineOperation:
				return !limited || yield(deadline)
			case core.DeadlineLeaseRenew, core.DeadlineLeaseFence, core.DeadlineQueuedActivation, core.DeadlineOwnerLogRetry:
				return yield(deadline)
			}
			panic("machine: unknown DeadlineKind")
		}
		for id, room := range m.cells.All() {
			if !room.Deadlines(id, pass) {
				return
			}
		}
		for _, op := range m.gate.Asked() {
			if !pass(core.Deadline{Kind: core.DeadlineOperation, ID: op}) {
				return
			}
		}
	}
}
