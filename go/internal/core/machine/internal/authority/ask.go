package authority

import "github.com/Cell-Objects/mitosis-go/go/internal/core"

func (l *Lease) MayAct(now Clocks, needsLease bool) bool {
	if !needsLease {
		return !l.Fenced()
	}
	current, ok := l.grant()
	return ok && current.validAt(now)
}

func (l *Lease) Until() (end Clocks, ok bool) {
	current, ok := l.grant()
	return current.ends(), ok
}

func (l *Lease) ReadyToServe(now Clocks, needsLease bool, toResume int) bool {
	current, _ := l.grant()
	return l.MayAct(now, needsLease) && current.rooms != ReadToResume && toResume == 0
}

func (l *Lease) OwnershipConfirmed(toConfirm int) bool {
	current, _ := l.grant()
	return current.rooms != ReadToConfirm && toConfirm == 0
}

func (l *Lease) Fenced() bool {
	switch l.stage.(type) {
	case fenced:
		return true
	case notStarted, reading, writing, held, waiting:
	}
	return false
}

func (l *Lease) Awaits() (op core.OpId, ok bool) {
	switch stage := l.stage.(type) {
	case reading:
		return stage.op, true
	case writing:
		return stage.op, true
	case notStarted, held, waiting, fenced:
	}
	return 0, false
}

func (l *Lease) Timers() []core.Timer {
	current, has := l.grant()
	fence := core.TimerNodeLeaseFence{Generation: current.timer}
	switch stage := l.stage.(type) {
	case held:
		return []core.Timer{core.TimerNodeLeaseRenew{Generation: current.timer}, fence}
	case waiting:
		return []core.Timer{core.TimerNodeLeaseRenew{Generation: stage.timer}}
	case reading, writing:
		if has {
			return []core.Timer{fence}
		}
	case notStarted, fenced:
	}
	return nil
}
