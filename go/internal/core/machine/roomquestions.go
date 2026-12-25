package machine

import (
	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/machine/internal/cells"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
)

func (m *Machine) Phase(id core.CellId) (phase core.Phase, ok bool) {
	room, known := m.cells.Room(id)
	if !known {
		return nil, false
	}
	return cells.View(room.Phase), true
}

func (m *Machine) AcceptedEpoch(id core.CellId) (epoch core.Epoch, ok bool) {
	room, _ := m.cells.Room(id)
	return room.Owned().Get()
}

func (m *Machine) CellGeneration(id core.CellId) (generation uint64, ok bool) {
	room, known := m.cells.Room(id)
	program, _ := room.OnEngine()
	return program.Version, known
}

func (m *Machine) IsActive(id core.CellId) bool {
	room, _ := m.cells.Room(id)
	return m.requests.Busy(id) || room.LiveSockets().Len() > 0
}

func (m *Machine) IsHibernatable(id core.CellId) bool {
	room, _ := m.cells.Room(id)
	return room.Stays() && !m.IsActive(id)
}

func (m *Machine) IsHibernated(id core.CellId) bool {
	room, _ := m.cells.Room(id)
	return room.Hibernates()
}

func (m *Machine) WebsocketCount(id core.CellId) uint {
	room, _ := m.cells.Room(id)
	return uint(room.LiveSockets().Len() + room.Asleep.Len())
}

func (m *Machine) HoldsWebsocket(id core.CellId, websocket core.WebSocketId) bool {
	room, _ := m.cells.Room(id)
	return room.LiveSockets().Has(websocket) || room.Asleep.Has(websocket)
}

func (m *Machine) AlarmOf(id core.CellId) (view core.AlarmView, ok bool) {
	room, _ := m.cells.Room(id)
	waits := func(alarm cells.Armed) {
		view.AtMs, view.Generation, view.Covered = alarm.AtMs, alarm.Timer, alarm.Covered
	}
	switch alarm := room.Alarm.(type) {
	case cells.NoAlarm:
		return core.AlarmView{}, false
	case cells.Armed:
		waits(alarm)
	case cells.Firing:
		waits(alarm.Was)
		view.Firing, view.Op = true, alarm.Op
	}
	source, _ := room.AlarmSource.Get()
	view.SourceEpoch, view.SourceSequence, view.Draining = source.Epoch, source.Sequence, m.draining
	return view, true
}

func (m *Machine) pinsOf(id core.CellId) (pins []core.DrainPin) {
	room, _ := m.cells.Room(id)
	live := room.LiveSockets()
	inside := m.requests.Inside(id)
	row := core.DrainPin{
		Cell: id, ActiveRequestCount: uint(len(inside)),
		RegularWebsocketCount: uint(live.Len() - live.Outbound()), OutboundWebsocketCount: uint(live.Outbound()),
	}
	if len(inside) == 0 {
		return []core.DrainPin{row}
	}
	for _, request := range inside {
		row.Request, row.OutputGateCount = option.Some(request), uint(m.gate.Barriers(request))
		pins = append(pins, row)
	}
	return pins
}

func phaseName(phase core.Phase) string {
	switch phase := phase.(type) {
	case core.PhaseInactive:
		return "inactive"
	case core.PhaseWaitingActivation:
		return "waiting_activation"
	case core.PhaseReadingOwner:
		return "reading_owner"
	case core.PhaseReadingNodeLease:
		return "reading_node_lease"
	case core.PhaseRecoveringOwnerLog:
		return "recovering_owner_log"
	case core.PhaseWaitingOwnerLogRecovery:
		return "waiting_owner_log_recovery"
	case core.PhaseReadingCapacity:
		return "reading_capacity"
	case core.PhaseWaitingCapacity:
		return "waiting_capacity"
	case core.PhaseAcquiring:
		return "acquiring"
	case core.PhaseReconcilingAcquire:
		return "reconciling_acquire"
	case core.PhaseRestoring:
		return "restoring"
	case core.PhaseStarting:
		return "starting"
	case core.PhasePublishing:
		return "publishing"
	case core.PhaseEnsuringDurability:
		return "ensuring_durability"
	case core.PhaseCleaning:
		if phase.Cause == (core.StopCauseSwap{}) {
			return "swapping"
		}
		return "cleaning"
	case core.PhaseDormant:
		return "dormant"
	case core.PhaseAdopting:
		return "adopting"
	case core.PhaseResident:
		return "resident"
	case core.PhaseRemote:
		return "remote"
	case core.PhaseFenced:
		return "fenced"
	}
	panic("machine: unknown Phase")
}
