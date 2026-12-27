package machine

import (
	"math/bits"

	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/arith"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/pressure"
)

type memory struct {
	headroom bool
	walk     option.Opt[walk]
}

type walk struct {
	over  pressure.Latches
	bytes uint64
	rooms uint
}

func (w walk) down() uint { return pressure.ReleaseTarget(w.rooms) }

func (m *Machine) shedding() bool { return m.memory.walk.IsSome() }

func (m memory) why() option.Opt[string] {
	last, sheds := m.walk.Get()
	switch {
	case !sheds:
		return option.None[string]()
	case last.over.RssHard:
		return option.Some(pressure.ShedRssHard)
	}
	return option.Some(pressure.ShedMemory)
}

func (s *step) measured(load pressure.Load, atMonoMs uint64) {
	s.memory.headroom = s.config.Pressure.HasHeadroom(load)
	last, sheds := s.memory.walk.Get()
	over, _ := s.config.Pressure.Classify(load, last.over)
	if over == (pressure.Latches{}) {
		s.memory.walk = option.None[walk]()
		s.placeNext()
		s.evictIdle(atMonoMs)
		return
	}
	next := walk{over: over, bytes: load.MetricBytes(pressure.WalkMetric(over)), rooms: load.ResidentCells}
	if sheds && pressure.WalkMetric(last.over) == pressure.WalkMetric(over) && s.stands(last, next.bytes) {
		next.bytes, next.rooms = last.bytes, last.rooms
	}
	s.memory.walk = option.Some(next)
	s.shedMore()
}

func (s *step) stands(last walk, bytes uint64) bool {
	done := s.cells.InMemory() <= last.down() && s.cells.Evicting() == 0
	rose := bytes > arith.SatAddU64(last.bytes, last.bytes/100)
	return done && !rose && !s.sheddingHelps(last, bytes)
}

func (s *step) sheddingHelps(last walk, bytes uint64) bool {
	if s.cells.CanEmptyAHeap(s.requests.BusyRooms()) {
		return true
	}
	here := s.cells.InMemory()
	left := arith.SatSubUint(last.rooms, here)
	if left == 0 {
		return true
	}
	high, low := bits.Mul64(arith.SatSubU64(last.bytes, bytes), uint64(here))
	if high >= uint64(left) {
		return true
	}
	back, _ := bits.Div64(high, low, uint64(left))
	target := s.config.Pressure.ResumeLine(pressure.WalkMetric(last.over)).UnwrapOr(0)
	return arith.SatSubU64(bytes, back) <= target
}

func (s *step) shedMore() {
	last, sheds := s.memory.walk.Get()
	for sheds && s.cells.Evicting() < s.config.MaxEvictions && s.cells.InMemory()-s.cells.Evicting() > last.down() {
		id, some := s.cells.ToShed(s.requests.Busy)
		if !some {
			if id, some = s.cells.ToShedLast(s.requests.Busy); !some || !s.shedOutbound(id) {
				return
			}
			continue
		}
		if !s.evict(id, s.givesAwayOnEvict()) {
			return
		}
	}
}

func (s *step) shedOutbound(id core.CellId) bool {
	room, _ := s.cells.Room(id)
	if !s.alarmCanWait(room) || !s.mayEvict(id) {
		return false
	}
	sockets := liveSockets(room)
	s.give(core.EffectCancelCellActivity{
		Cell: id, Requests: []core.RequestId{}, Websockets: sockets, KeepHibernatable: true, GoingAway: true,
	})
	for _, socket := range sockets {
		s.cells.CloseSocket(id, socket)
	}
	return s.evict(id, s.givesAwayOnEvict())
}

const idlePassed = 100

func (s *step) evictIdle(nowMonoMs uint64) {
	idleMs, some := s.config.IdleEvictMs.Get()
	if !some || s.shedding() {
		return
	}
	for passed := 0; passed < idlePassed && s.cells.Evicting() < s.config.MaxEvictions; {
		id, some := s.cells.ToEvictIdle(s.requests.Busy, nowMonoMs, idleMs)
		if !some || !s.mayEvict(id) {
			return
		}
		if !s.evict(id, false) {
			s.must(s.cells.HadToStay(id, nowMonoMs), "to note that the room had to stay")
			passed++
		}
	}
}

func (s *step) givesAwayOnEvict() bool {
	return s.config.OwnershipOnEvict == core.OwnershipOnEvictRelease
}
