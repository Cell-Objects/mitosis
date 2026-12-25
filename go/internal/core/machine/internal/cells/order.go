package cells

import (
	"encoding/binary"
	"math"
	"strings"

	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
)

func sortKey(id core.CellId, numbers ...uint64) string {
	key := make([]byte, 0, 8*len(numbers)+len(id))
	for _, number := range numbers {
		key = binary.BigEndian.AppendUint64(key, number)
	}
	return string(append(key, id...))
}

func highestFirst(number uint64) uint64 { return math.MaxUint64 - number }

func noFirst(yes bool) uint64 {
	if yes {
		return 1
	}
	return 0
}

func (r Room) drainKey(id core.CellId) option.Opt[string] {
	if _, resident := r.Phase.(Resident); !resident {
		return option.None[string]()
	}
	return option.Some(sortKey(id, noFirst(!isQueueBroker(id)), highestFirst(r.Use.Requests),
		highestFirst(r.Use.LastRequest), highestFirst(r.Use.LastMonoMs)))
}

func (r Room) shedKey(id core.CellId) option.Opt[string] {
	switch r.Phase.(type) {
	case Resident, Quiescing, Swapping:
	case Inactive, WaitingActivation, ReadingOwner, ReadingNodeLease, RecoveringOwnerLog, WaitingOwnerLogRecovery,
		ReadingCapacity, WaitingCapacity, Acquiring, ReconcilingAcquire, Restoring, Starting, Publishing,
		EnsuringDurability, Cleaning, Dormant, HandingOff, Adopting, Remote, Fenced:
		return option.None[string]()
	}
	if r.live().Len() > 0 || !r.alarmMayBeLeft() {
		return option.None[string]()
	}
	return option.Some(r.shedOrder(id))
}

func (r Room) shedOrder(id core.CellId) string {
	refused, wasRefused := r.Use.RefusedMonoMs.Get()
	return sortKey(id, noFirst(wasRefused), refused, r.Use.LastMonoMs)
}

func (r Room) shedLastKey(id core.CellId) option.Opt[string] {
	if _, resident := r.Phase.(Resident); !resident {
		return option.None[string]()
	}
	live := r.live()
	if live.Len() == 0 || live.Len() != live.Outbound() || !r.alarmMayBeLeft() {
		return option.None[string]()
	}
	return option.Some(r.shedOrder(id))
}

func (r Room) alarmMayBeLeft() bool {
	switch alarm := r.Alarm.(type) {
	case NoAlarm:
		return true
	case Armed:
		return alarm.Covered
	case Firing:
		return false
	}
	panic("cells: unknown Alarm")
}

func (r Room) moveKey(id core.CellId) option.Opt[string] {
	if !r.releasable() {
		return option.None[string]()
	}
	return option.Some(sortKey(id, r.Use.LastMonoMs))
}

func (r Room) releasable() bool {
	dormant, ok := r.Phase.(Dormant)
	return ok && !dormant.OwesRestore && r.Release.IsNone()
}

const queueBrokers = "__Queue:"

func isQueueBroker(id core.CellId) bool { return strings.HasPrefix(id, queueBrokers) }
