package machine

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/machine/internal/cells"
)

func (m *Machine) Validate() error {
	wrong := slices.Concat(m.CheckDerived(), m.tooMany(), m.strangers(), m.neverEnds(), m.passedOver(), m.numbersTwice())
	if len(wrong) == 0 {
		return nil
	}
	return errors.New(strings.Join(wrong, "\n"))
}

func (m *Machine) tooMany() (wrong []string) {
	atMost := func(limit uint, n uint, what string) {
		if n > limit {
			wrong = append(wrong, fmt.Sprintf("%d %s, and at most %d are allowed", n, what, limit))
		}
	}
	atMost(m.config.MaxResident, m.Occupied(), "rooms are in memory")
	atMost(m.config.MaxActivations, m.Activating(), "rooms have a place for a cold start")
	leaving := m.config.MaxEvictions
	if m.draining {
		leaving = max(leaving, m.config.MaxReleases)
	}
	atMost(leaving, m.Evicting(), "rooms are leaving memory")
	return wrong
}

func (m *Machine) strangers() (wrong []string) {
	say := func(format string, args ...any) { wrong = append(wrong, fmt.Sprintf(format, args...)) }
	for _, id := range slices.Sorted(m.requests.Rooms()) {
		room, known := m.cells.Room(id)
		if !known {
			say("somebody asks for room %s, and the node does not know it", id)
		}
		if _, answers := room.Program(); !answers && m.requests.Busy(id) {
			say("requests %v are inside room %s, and it does not run", m.requests.Inside(id), id)
		}
	}
	kept := maps.Collect(m.gate.Rooms())
	for _, id := range slices.Sorted(maps.Keys(kept)) {
		room, _ := m.cells.Room(id)
		if program, answers := room.Program(); !answers || program.Epoch != kept[id] {
			say("the gate keeps something of epoch %d of room %s, and that program does not run", kept[id], id)
		}
	}
	for request, id := range m.gate.Held() {
		if inside, is := m.requests.RoomInside(request); !is || inside != id {
			say("an answer of request %d waits for a save of room %s, and the request is not inside it", request, id)
		}
	}
	slices.Sort(wrong)
	return wrong
}

func (m *Machine) neverEnds() (wrong []string) {
	limited := m.config.OperationDeadlineMs.IsSome()
	for id, room := range m.cells.All() {
		if limited && room.WaitsWithoutEnd() {
			wrong = append(wrong, fmt.Sprintf("room %s stands in a queue, and no timer ends that", id))
		}
		if room.NeedsProof() && !m.gate.ProvesSaves(id) {
			wrong = append(wrong, fmt.Sprintf("room %s has saved something, and nobody proves it", id))
		}
	}
	return wrong
}

func (m *Machine) passedOver() (wrong []string) {
	s := step{Machine: m}
	renews := !m.draining && s.mayAct() && m.cells.Renewing() < m.config.MaxReleases
	for id, room := range m.cells.All() {
		if room.PassedOver && s.quiet(id) {
			wrong = append(wrong, fmt.Sprintf("a new version has passed over room %s, which could take it", id))
		}
		if _, goesOn := room.Phase.(cells.Resident); goesOn && room.Release.IsNone() && renews && s.doorCloses(id) {
			wrong = append(wrong, fmt.Sprintf("the last seconds of room %s have begun, and its door is open", id))
		}
	}
	return wrong
}

func (m *Machine) numbersTwice() (wrong []string) {
	seen := map[core.OpId]string{}
	note := func(op core.OpId, who string) {
		if other, twice := seen[op]; twice {
			wrong = append(wrong, fmt.Sprintf("%s and %s both wait for operation %d", other, who, op))
		}
		if op >= m.nextOp {
			wrong = append(wrong, fmt.Sprintf("%s waits for operation %d, and %d is the next free number", who, op, m.nextOp))
		}
		seen[op] = who
	}
	if op, waits := m.lease.Awaits(); waits {
		note(op, "the lease")
	}
	for id, room := range m.cells.All() {
		for _, op := range room.Ops() {
			note(op, "room "+id)
		}
	}
	for _, op := range m.gate.Asked() {
		note(op, "the gate")
	}
	for op := range m.lateStarts.Range() {
		note(op, "a late start")
	}
	return wrong
}
