package machine

import (
	"slices"

	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/machine/internal/authority"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/ordered"
)

func (m *Machine) Node() core.NodeId { return m.node }

func (m *Machine) IsFenced() bool { return m.lease.Fenced() }

func (m *Machine) NodeAuthoritative() bool {
	return m.lease.MayAct(m.lastSeen(), m.config.RequireNodeLease)
}

func (m *Machine) lastSeen() authority.Clocks {
	return authority.Clocks{WallMs: m.time.stepMs, MonoMs: m.time.monoMs}
}

func (m *Machine) OwnershipConfirmed() bool {
	return m.lease.OwnershipConfirmed(int(m.cells.Counts().Confirming))
}

func (m *Machine) ReadyToServe() bool {
	now := m.lastSeen()
	return m.ReadyToServeAt(now.WallMs, now.MonoMs)
}

func (m *Machine) ReadyToServeAt(nowMs, nowMonoMs uint64) bool {
	now := authority.Clocks{WallMs: nowMs, MonoMs: max(nowMonoMs, m.time.monoMs)}
	return m.lease.ReadyToServe(now, m.config.RequireNodeLease, int(m.cells.Counts().Resuming))
}

func (m *Machine) Draining() bool { return m.draining }

func (m *Machine) ShedReason() (reason string, ok bool) { return m.memory.why().Get() }

func (m *Machine) Shedding() bool { return m.shedding() }

func (m *Machine) MemoryHeadroom() bool { return m.memory.headroom }

func (m *Machine) CurrentGeneration() uint64 {
	if last := len(m.versions.came) - 1; last >= 0 {
		return m.versions.came[last].Id
	}
	return 0
}

func (m *Machine) Occupied() uint { return m.cells.InMemory() }

func (m *Machine) OwnedCells() uint { return m.cells.Ours() }

func (m *Machine) HostWebsockets() uint { return m.cells.Sockets() }

func (m *Machine) Waiting() []core.CellId {
	return append([]core.CellId{}, m.cells.QueuedForPlace()...)
}

func (m *Machine) ActivationWaiting() []core.CellId {
	return append([]core.CellId{}, m.cells.QueuedForStart()...)
}

func (m *Machine) Activating() uint { return m.cells.ColdStarts() }

func (m *Machine) ActivationBacklog() uint {
	return m.cells.ColdStarts() + m.cells.Counts().QueuedForStart
}

func (m *Machine) Quiescing() uint {
	counts := m.cells.Counts()
	return counts.Quiescing + counts.Swapping
}

func (m *Machine) Evicting() uint { return m.cells.Evicting() }

func (m *Machine) Releasing() uint { return m.cells.Counts().Releasing }

func (m *Machine) Adopting() uint { return m.cells.Counts().Adopting }

func (m *Machine) HandoffsInFlight() uint { return m.cells.Moving() }

func (m *Machine) HandedOff() uint64 { return m.activity.HandedOff }

func (m *Machine) Swapping() (rooms uint) {
	for _, room := range m.cells.All() {
		if room.ChangesVersion() {
			rooms++
		}
	}
	return rooms
}

func (m *Machine) Residents() []core.CellId {
	ids := []core.CellId{}
	for id, room := range m.cells.All() {
		if _, answers := room.Program(); answers {
			ids = append(ids, id)
		}
	}
	return ids
}

func (m *Machine) PresenceSnapshot() core.PresenceSnapshot {
	present := []core.PresenceCell{}
	for id, room := range m.cells.All() {
		if program, answers := room.Program(); answers {
			present = append(present, core.PresenceCell{Id: id, Epoch: program.Epoch})
		}
	}
	return core.PresenceSnapshot{Serving: m.ReadyToServe(), Cells: present, Activity: m.activity}
}

func (m *Machine) ResidentIsolates() []core.HeapId {
	heaps := []core.HeapId{}
	for _, room := range m.cells.All() {
		program, _ := room.Program()
		if heap, known := program.Heap.Get(); known && room.Stays() {
			heaps = append(heaps, heap)
		}
	}
	return heaps
}

func (m *Machine) KeptUnfolded() []core.CellId {
	ids := []core.CellId{}
	for id, room := range m.cells.All() {
		if room.OwesRestore() {
			ids = append(ids, id)
		}
	}
	return ids
}

func (m *Machine) PhaseSnapshotForTest() ordered.OrderedMap[core.CellId, core.Phase] {
	var phases ordered.OrderedMap[core.CellId, core.Phase]
	for id := range m.cells.All() {
		phase, _ := m.Phase(id)
		phases.Set(id, phase)
	}
	return phases
}

func (m *Machine) PhaseCensus() []core.PhaseCount {
	var counts ordered.OrderedMap[string, uint]
	for id := range m.cells.All() {
		phase, _ := m.Phase(id)
		name := phaseName(phase)
		n, _ := counts.Get(name)
		counts.Set(name, n+1)
	}
	census := make([]core.PhaseCount, 0, counts.Len())
	for name, n := range counts.Range() {
		census = append(census, core.PhaseCount{Name: name, Cells: n})
	}
	return census
}

func (m *Machine) DrainPins() []core.DrainPin {
	held := append(m.cells.Quiescing(), m.cells.Swapping()...)
	slices.Sort(held)
	pins := []core.DrainPin{}
	for _, id := range held {
		pins = append(pins, m.pinsOf(id)...)
	}
	return pins
}
