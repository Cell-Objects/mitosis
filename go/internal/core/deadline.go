package core

type DeadlineKind uint8

const (
	DeadlineLeaseRenew DeadlineKind = iota
	DeadlineLeaseFence
	DeadlineCellAlarm
	DeadlineOperation
	DeadlineQueuedActivation
	DeadlineOwnerLogRetry
)

type Deadline struct {
	Kind DeadlineKind
	Cell CellId
	ID   uint64
}

func DeadlineOf(timer Timer) Deadline {
	switch timer := timer.(type) {
	case TimerNodeLeaseRenew:
		return Deadline{Kind: DeadlineLeaseRenew, ID: timer.Generation}
	case TimerNodeLeaseFence:
		return Deadline{Kind: DeadlineLeaseFence, ID: timer.Generation}
	case TimerCellAlarm:
		return Deadline{Kind: DeadlineCellAlarm, Cell: timer.Cell, ID: timer.Generation}
	case TimerOperationDeadline:
		return Deadline{Kind: DeadlineOperation, ID: timer.Op}
	case TimerQueuedActivation:
		return Deadline{Kind: DeadlineQueuedActivation, Cell: timer.Cell, ID: timer.Generation}
	case TimerOwnerLogRecoveryRetry:
		return Deadline{Kind: DeadlineOwnerLogRetry, Cell: timer.Cell, ID: timer.Generation}
	}
	panic("core: unknown Timer")
}

func (d Deadline) Timer() Timer {
	switch d.Kind {
	case DeadlineLeaseRenew:
		return TimerNodeLeaseRenew{Generation: d.ID}
	case DeadlineLeaseFence:
		return TimerNodeLeaseFence{Generation: d.ID}
	case DeadlineCellAlarm:
		return TimerCellAlarm{Cell: d.Cell, Generation: d.ID}
	case DeadlineOperation:
		return TimerOperationDeadline{Op: d.ID}
	case DeadlineQueuedActivation:
		return TimerQueuedActivation{Cell: d.Cell, Generation: d.ID}
	case DeadlineOwnerLogRetry:
		return TimerOwnerLogRecoveryRetry{Cell: d.Cell, Generation: d.ID}
	}
	panic("core: unknown DeadlineKind")
}
