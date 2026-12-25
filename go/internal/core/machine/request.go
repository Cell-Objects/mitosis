package machine

import (
	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/arith"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/machine/internal/cells"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/machine/internal/placement"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/machine/internal/requests"
)

func (s *step) knock(request core.RequestId, id core.CellId, want requests.Want) {
	if s.admit(request, id, want) {
		s.receive(request, id)
	}
}

func (s *step) admit(request core.RequestId, id core.CellId, want requests.Want) bool {
	switch s.requests.Admit(request, id, want).(type) {
	case requests.Admitted:
		return true
	case requests.NumberInUse:
		return false
	}
	panic("machine: unknown Admission")
}

func (s *step) socketMessage(request core.RequestId, id core.CellId, socket core.WebSocketId) {
	if !s.admit(request, id, requests.AnyPlace) {
		return
	}
	if room, _ := s.cells.Room(id); s.mayAct() && room.LetsMessageIn(socket) {
		s.letIn(request, id, requests.SocketMessage)
		return
	}
	s.receive(request, id)
}

func (s *step) gatePass(request core.RequestId, id core.CellId) {
	if !s.admit(request, id, requests.AnyPlace) {
		return
	}
	room, _ := s.cells.Room(id)
	_, alarmRuns := room.Alarm.(cells.Firing)
	runs := s.mayAct() && (s.requests.HasOwnWork(id) || alarmRuns)
	switch {
	case runs && room.WasCut():
		s.refuse(request, core.RequestErrorNodeUnavailable)
	case runs && !s.draining && room.LetsGateIn():
		s.letIn(request, id, requests.GatePass)
	default:
		s.receive(request, id)
	}
}

func (s *step) receive(request core.RequestId, id core.CellId) {
	if s.lease.Fenced() {
		s.refuse(request, core.RequestErrorNodeFenced)
		return
	}
	if !s.mayAct() {
		s.refuse(request, core.RequestErrorNodeUnavailable)
		return
	}
	room, _ := s.cells.Room(id)
	switch phase := room.Phase.(type) {
	case cells.Resident:
		s.letIn(request, id, requests.Ordinary)
	case cells.EnsuringDurability:
		if !s.draining {
			s.callOff(id, core.EvictCancellationActivity)
		}
	case cells.Cleaning:
		s.receiveWhileStopping(id, phase)
	case cells.Dormant:
		s.receiveAsleep(request, id, room)
	case cells.Remote:
		s.receiveElsewhere(request, id, phase)
	case cells.Inactive:
		if s.draining {
			s.refuse(request, core.RequestErrorNodeUnavailable)
		} else {
			s.setOut(id)
		}
	case cells.Starting:
		if phase.TimedOut {
			s.refuse(request, core.RequestErrorRuntimeFailed)
		}
	case cells.Fenced:
		s.refuse(request, core.RequestErrorNodeFenced)
	case cells.WaitingActivation, cells.ReadingOwner, cells.ReadingNodeLease, cells.RecoveringOwnerLog,
		cells.WaitingOwnerLogRecovery, cells.ReadingCapacity, cells.WaitingCapacity, cells.Acquiring,
		cells.ReconcilingAcquire, cells.Restoring, cells.Publishing:
	case cells.Quiescing, cells.Swapping, cells.HandingOff, cells.Adopting:
	}
}

func (s *step) receiveWhileStopping(id core.CellId, stopping cells.Cleaning) {
	switch stopping.Stop.(type) {
	case cells.Evict:
		if first := s.requests.WaitingLen(id) == 1; first && !s.draining {
			s.give(core.EffectAbandonEvictionStop{Op: stopping.Op, Cell: id})
		}
	case cells.CleanUp, cells.Swap, cells.Reset:
	}
}

func (s *step) receiveAsleep(request core.RequestId, id core.CellId, room cells.Room) {
	admitted, _ := s.requests.Get(request)
	switch {
	case admitted.Stage == requests.Stage(requests.Waiting{For: requests.OwnerOnly}):
	case !s.draining:
		s.setOut(id)
	case !room.AnsweredWhenNodeStops():
		s.refuse(request, core.RequestErrorNodeUnavailable)
	default:
	}
}

func (s *step) receiveElsewhere(request core.RequestId, id core.CellId, remote cells.Remote) {
	switch s.others.Reuse(routeOf(remote), s.fleetNow()).(type) {
	case placement.ReuseIt:
		s.send(request, routeOf(remote).To)
	case placement.ReuseRenewed:
		s.activity.RemoteRouteRenewals = arith.SatAddU64(s.activity.RemoteRouteRenewals, 1)
		s.send(request, routeOf(remote).To)
	case placement.LookAgain:
		if _, uncached := remote.Cache.(core.RemoteCacheUncached); !uncached {
			s.activity.RemoteRouteRefreshes = arith.SatAddU64(s.activity.RemoteRouteRefreshes, 1)
		}
		s.setOut(id)
	}
}

func (s *step) letIn(request core.RequestId, id core.CellId, as requests.Work) {
	s.answered(s.requests.Complete(request, requests.Here{As: as}))
	s.must(s.cells.Answers(id, request, s.time.monoMs), "to let a request in")
}

func (s *step) letAllIn(id core.CellId) {
	for _, request := range s.requests.Waiting(id) {
		s.letIn(request, id, requests.Ordinary)
	}
}

func (s *step) send(request core.RequestId, to core.RouteRemote) {
	s.answered(s.requests.Complete(request, requests.Elsewhere{Route: to}))
	s.activity.Proxied = arith.SatAddU64(s.activity.Proxied, 1)
}

func (s *step) sendAll(id core.CellId, to core.RouteRemote) {
	for _, sent := range s.requests.CompleteAll(id, requests.Elsewhere{Route: to}) {
		s.give(sent)
		s.activity.Proxied = arith.SatAddU64(s.activity.Proxied, 1)
	}
}

func (s *step) refuse(request core.RequestId, why core.RequestError) {
	s.answered(s.requests.Refuse(request, why))
}

func (s *step) refuseAll(id core.CellId, why core.RequestError) {
	for _, refused := range s.requests.RefuseAll(id, why) {
		s.give(refused)
	}
}

func (s *step) answered(done requests.Completion) {
	switch done := done.(type) {
	case requests.Answered:
		s.give(done.Effect)
	case requests.AnsweredBefore, requests.NobodyThere:
		s.must(false, "to answer a request that does not wait")
	}
}

func (s *step) finished(request core.RequestId) {
	switch how := s.requests.Finish(request, s.gate.Holds(request)).(type) {
	case requests.Ended:
		s.cells.Answered(how.Room, request, s.time.monoMs)
		s.makeRoom()
	case requests.HeldBack:
	case requests.GaveUp, requests.NothingEnded:
		s.makeRoom()
	}
}

func (s *step) cancelled(request core.RequestId) {
	switch how := s.requests.Cancel(request, s.gate.Holds(request)).(type) {
	case requests.Ended:
		s.cells.Answered(how.Room, request, s.time.monoMs)
		s.makeRoom()
	case requests.GaveUp:
		if room, _ := s.cells.Room(how.Room); s.unwanted(how.Room) {
			if _, waits := room.InQueue(); waits {
				s.settle(how.Room)
			}
		}
	case requests.HeldBack, requests.NothingEnded:
	}
}
