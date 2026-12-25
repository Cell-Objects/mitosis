package stepcodec

import (
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/ordered"
)

type Core interface {
	Node() core.NodeId
	IsFenced() bool
	NodeAuthoritative() bool
	OwnershipConfirmed() bool
	Draining() bool
	ReadyToServe() bool
	ShedReason() (reason string, ok bool)
	Shedding() bool
	MemoryHeadroom() bool
	HostWebsockets() uint
	Occupied() uint
	OwnedCells() uint
	Residents() []core.CellId
	Quiescing() uint
	DrainPins() []core.DrainPin
	PresenceSnapshot() core.PresenceSnapshot
	ResidentIsolates() []core.HeapId
	Waiting() []core.CellId
	ActivationWaiting() []core.CellId
	Activating() uint
	Evicting() uint
	PhaseCensus() []core.PhaseCount
	ActivationBacklog() uint
	Releasing() uint
	Adopting() uint
	HandoffsInFlight() uint
	HandedOff() uint64
	CurrentGeneration() uint64
	Swapping() uint
	PhaseSnapshotForTest() ordered.OrderedMap[core.CellId, core.Phase]
	AcceptedEpoch(id core.CellId) (epoch core.Epoch, ok bool)
	CellGeneration(id core.CellId) (generation uint64, ok bool)
	IsActive(id core.CellId) bool
	IsHibernated(id core.CellId) bool
	IsHibernatable(id core.CellId) bool
	WebsocketCount(id core.CellId) uint
	Validate() error
}

type counting interface {
	DrainTableVisitsForTest() uint64
	StepSafetyObserverSnapshot() core.StepSafetyObserverSnapshot
}

func countersOf(s Core) (counting, bool) {
	state, ok := s.(counting)
	return state, ok
}

var counters = []string{"drain_visits", "safety"}

var digestFields = []struct {
	name  string
	write func(b *strings.Builder, s Core)
}{
	{"node", func(b *strings.Builder, s Core) { Write(b, s.Node()) }},
	{"fenced", func(b *strings.Builder, s Core) { Write(b, s.IsFenced()) }},
	{"authoritative", func(b *strings.Builder, s Core) { Write(b, s.NodeAuthoritative()) }},
	{"confirmed", func(b *strings.Builder, s Core) { Write(b, s.OwnershipConfirmed()) }},
	{"draining", func(b *strings.Builder, s Core) { Write(b, s.Draining()) }},
	{"ready", func(b *strings.Builder, s Core) { Write(b, s.ReadyToServe()) }},
	{"shed_reason", func(b *strings.Builder, s Core) {
		reason, ok := s.ShedReason()
		Write(b, option.Opt[string]{Value: reason, Ok: ok})
	}},
	{"shedding", func(b *strings.Builder, s Core) { Write(b, s.Shedding()) }},
	{"headroom", func(b *strings.Builder, s Core) { Write(b, s.MemoryHeadroom()) }},
	{"host_websockets", func(b *strings.Builder, s Core) { Write(b, s.HostWebsockets()) }},
	{"occupied", func(b *strings.Builder, s Core) { Write(b, s.Occupied()) }},
	{"owned", func(b *strings.Builder, s Core) { Write(b, s.OwnedCells()) }},
	{"residents", func(b *strings.Builder, s Core) { Write(b, s.Residents()) }},
	{"quiescing", func(b *strings.Builder, s Core) { Write(b, s.Quiescing()) }},
	{"drain_visits", func(b *strings.Builder, s Core) {
		if state, ok := countersOf(s); ok {
			Write(b, state.DrainTableVisitsForTest())
		}
	}},
	{"pins", func(b *strings.Builder, s Core) { Write(b, s.DrainPins()) }},
	{"presence", func(b *strings.Builder, s Core) { Write(b, s.PresenceSnapshot()) }},
	{"isolates", func(b *strings.Builder, s Core) { Write(b, s.ResidentIsolates()) }},
	{"waiting", func(b *strings.Builder, s Core) { Write(b, s.Waiting()) }},
	{"activation_waiting", func(b *strings.Builder, s Core) { Write(b, s.ActivationWaiting()) }},
	{"activating", func(b *strings.Builder, s Core) { Write(b, s.Activating()) }},
	{"evicting", func(b *strings.Builder, s Core) { Write(b, s.Evicting()) }},
	{"census", census},
	{"backlog", func(b *strings.Builder, s Core) { Write(b, s.ActivationBacklog()) }},
	{"releasing", func(b *strings.Builder, s Core) { Write(b, s.Releasing()) }},
	{"adopting", func(b *strings.Builder, s Core) { Write(b, s.Adopting()) }},
	{"handoffs", func(b *strings.Builder, s Core) { Write(b, s.HandoffsInFlight()) }},
	{"handed_off", func(b *strings.Builder, s Core) { Write(b, s.HandedOff()) }},
	{"generation", func(b *strings.Builder, s Core) { Write(b, s.CurrentGeneration()) }},
	{"swapping", func(b *strings.Builder, s Core) { Write(b, s.Swapping()) }},
	{"safety", safety},
	{"cells", cells},
	{"validate", func(b *strings.Builder, s Core) {
		if err := s.Validate(); err != nil {
			b.WriteString("Err(" + strconv.Quote(err.Error()) + ")")
			return
		}
		b.WriteString("Ok(())")
	}},
}

func Digest(s Core, without ...string) string {
	var b strings.Builder
	b.Grow(2048)
	_, counts := countersOf(s)
	for _, field := range digestFields {
		if slices.Contains(without, field.name) || !counts && slices.Contains(counters, field.name) {
			continue
		}
		if b.Len() > 0 {
			b.WriteByte(' ')
		}
		b.WriteString(field.name)
		b.WriteByte('=')
		field.write(&b, s)
	}
	return b.String()
}

func DigestDiff(expected, actual string) []string {
	left, right := splitDigest(expected), splitDigest(actual)
	var differing []string
	for _, field := range digestFields {
		if left[field.name] != right[field.name] {
			differing = append(differing, field.name)
		}
	}
	return differing
}

func splitDigest(digest string) map[string]string {
	out := map[string]string{}
	name, start := "", 0
	next := 0
	quoted := false
	for at := 0; at < len(digest); at++ {
		switch {
		case quoted && digest[at] == '\\':
			at++
			continue
		case digest[at] == '"':
			quoted = !quoted
			continue
		case quoted || at > 0 && digest[at] != ' ':
			continue
		}
		rest := strings.TrimPrefix(digest[at:], " ")
		for i := next; i < len(digestFields); i++ {
			if !strings.HasPrefix(rest, digestFields[i].name+"=") {
				continue
			}
			if name != "" {
				out[name] = digest[start:at]
			}
			name, next = digestFields[i].name, i+1
			start = len(digest) - len(rest) + len(name) + 1
			break
		}
	}
	out[name] = digest[start:]
	return out
}

func census(b *strings.Builder, s Core) {
	b.WriteByte('[')
	for i, count := range s.PhaseCensus() {
		separate(b, i)
		fmt.Fprintf(b, "(%q, %d)", count.Name, count.Cells)
	}
	b.WriteByte(']')
}

func safety(b *strings.Builder, s Core) {
	state, ok := countersOf(s)
	if !ok {
		return
	}
	snapshot := state.StepSafetyObserverSnapshot()
	fmt.Fprintf(b, "StepSafetyObserverSnapshot { occupied_counter: %d", snapshot.OccupiedCounter)
	for _, ids := range []struct {
		name string
		set  *ordered.OrderedSet[string]
	}{
		{"capacity_holder_ids", &snapshot.CapacityHolderIds},
		{"activation_permit_ids", &snapshot.ActivationPermitIds},
		{"activation_holder_ids", &snapshot.ActivationHolderIds},
	} {
		b.WriteString(", " + ids.name + ": {")
		i := 0
		for id := range ids.set.Range() {
			separate(b, i)
			b.WriteString(strconv.Quote(id))
			i++
		}
		b.WriteByte('}')
	}
	b.WriteString(" }")
}

func cells(b *strings.Builder, s Core) {
	b.WriteByte('[')
	phases := s.PhaseSnapshotForTest()
	i := 0
	for id, phase := range phases.Range() {
		separate(b, i)
		i++
		var epoch option.Opt[core.Epoch]
		var generation option.Opt[uint64]
		epoch.Value, epoch.Ok = s.AcceptedEpoch(id)
		generation.Value, generation.Ok = s.CellGeneration(id)
		b.WriteString("(" + strconv.Quote(id) + ", ")
		writeVariant(b, phase, "Phase")
		b.WriteString(", ")
		Write(b, epoch)
		fmt.Fprintf(b, ", %t, %t, %t, %d, ", s.IsActive(id), s.IsHibernated(id), s.IsHibernatable(id), s.WebsocketCount(id))
		Write(b, generation)
		b.WriteByte(')')
	}
	b.WriteByte(']')
}

func separate(b *strings.Builder, i int) {
	if i > 0 {
		b.WriteString(", ")
	}
}
