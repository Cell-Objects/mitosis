package authority

import "github.com/Cell-Objects/mitosis-go/go/internal/core"

func (l *Lease) FenceTimerFired(timer uint64, at Clocks) []Step {
	if current, ok := l.grant(); ok && timer == current.timer {
		return l.NoticeEnd(at)
	}
	return nil
}

func (l *Lease) NoticeEnd(now Clocks) []Step {
	if current, ok := l.grant(); ok && !current.validAt(now) {
		return l.ranOut()
	}
	return nil
}

func (l *Lease) ranOut() []Step { return l.lose(core.HaltReasonNodeLeaseExpired) }

func (l *Lease) Fence() []Step { return l.lose(core.HaltReasonNodeLeaseExpired) }

func (l *Lease) lose(reason core.HaltReason) []Step {
	if l.Fenced() {
		return []Step{Halt{Reason: reason}}
	}
	l.stage = fenced{}
	return []Step{Lost{}, Halt{Reason: reason}}
}
