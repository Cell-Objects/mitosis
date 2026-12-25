package machine

import (
	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/arith"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/machine/internal/requests"
)

type step struct {
	*Machine
	orders []core.Effect
	halt   []core.Effect
	at     moment
}

func (m *Machine) Step(event core.Event, wallMs uint64) []core.Effect {
	s := m.begin(event, wallMs)
	s.followLease(s.lease.NoticeEnd(s.now()))
	return s.finish(event)
}

func (m *Machine) begin(event core.Event, wallMs uint64) *step {
	s := &step{Machine: m}
	s.moveClocks(event, wallMs)
	s.at = moment{s.time.seenMs, s.time.monoMs}
	return s
}

func (s *step) finish(event core.Event) []core.Effect {
	s.do(event)
	s.after()
	return append(s.orders, s.halt...)
}

func (s *step) must(done bool, what string) {
	if !done {
		panic("machine: the folder refused: " + what)
	}
}

func (s *step) give(orders ...core.Effect) { s.orders = append(s.orders, orders...) }

func (s *step) Op() core.OpId {
	op := s.nextOp
	s.nextOp = following(op)
	return op
}

func (s *step) Timer() uint64 {
	timer := s.nextTimer
	s.nextTimer = following(timer)
	return timer
}

func following(number uint64) uint64 {
	next, ok := arith.CheckedAddU64(number, 1)
	if !ok {
		panic("machine: no numbers are left")
	}
	return next
}

func (s *step) do(event core.Event) {
	switch event := event.(type) {
	case core.EventStartNodeLease:
		s.followLease(s.lease.Start(event, s.now(), s))
	case core.EventSelfNodeLeaseRead:
		s.followLease(s.lease.ReadAnswered(event, s.now(), s))
	case core.EventNodeLeaseCasCompleted:
		s.followLease(s.lease.WriteAnswered(event, s.now(), s))
	case core.EventNudgeNodeLease:
		s.followLease(s.lease.Nudge(event, s))
	case core.EventNodeFenced:
		s.followLease(s.lease.Fence())
	case core.EventLocalCellsRead:
		s.roomsOnDisk(event.Result)
	case core.EventTimerFired:
		s.timerFired(event)

	case core.EventRequest:
		s.knock(event.Request, event.Cell, requests.AnyPlace)
	case core.EventRequestAt:
		s.knock(event.Request, event.Cell, requests.AnyPlace)
	case core.EventCapacityRequestAt:
		s.knock(event.Request, event.Cell, requests.PlaceHere)
	case core.EventHandoffRequestAt:
		s.knock(event.Request, event.Cell, requests.OwnerOnly)
	case core.EventWebSocketRequestAt:
		s.socketMessage(event.Request, event.Cell, event.Websocket)
	case core.EventGateRequestAt:
		s.gatePass(event.Request, event.Cell)
	case core.EventActivityFinished:
		s.finished(event.Request)
	case core.EventCancel:
		s.cancelled(event.Request)

	case core.EventOutput:
		s.answerReady(event)
	case core.EventOutputAt:
		s.answerReady(core.EventOutput{
			Request: event.Request, Channel: event.Channel,
			Position: event.Position, Observed: event.Observed, Epoch: event.Epoch,
		})
	case core.EventDurableReached:
		s.followGate(s.gate.Stored(event.Op, event.Result, event.Source, s.leaseNow()))
	case core.EventOwnershipVerified:
		s.followGate(s.gate.OwnerChecked(event.Op, event.Result, s.leaseNow()))
	case core.EventSaved:
		s.saved(event.Cell, event.Epoch, event.Position)
	case core.EventWebSocketOpened:
		s.socketOpened(event.Cell, event.Websocket, event.Kind)
	case core.EventWebSocketClosed:
		s.socketClosed(event.Cell, event.Websocket)

	case core.EventOwnerRead:
		s.ownerAnswered(event.Op, event.NowMs, event.Result)
	case core.EventNodeLeaseRead:
		s.leaseAnswered(event.Op, event.Result)
	case core.EventNodeLogRecovered:
		s.logAnswered(event.Op, event.Result)
	case core.EventCapacityPeersRead:
		s.loadsAnswered(event.Op, event.NowMs, event.Result)
	case core.EventOwnerCasCompleted:
		s.claimAnswered(event.Op, event.Result)
	case core.EventRestoreCompleted:
		s.restoreAnswered(event.Op, event.Result)
	case core.EventRuntimeStarted:
		s.startAnswered(event)
	case core.EventPublished:
		s.publishAnswered(event.Op, event.Result)
	case core.EventInvalidateRemote:
		s.callFailed(event.Cell, event.Node, event.Epoch)
	case core.EventFleetLeasesSampled:
		s.others.FleetSeen(event.Peers, event.IssuedMonoMs, event.ReceivedMs, s.fleetNow())

	case core.EventReleaseAll:
		s.giveAllAway()
	case core.EventGenerationChanged:
		s.newVersion(event)

	case core.EventEvict:
		s.evict(event.Cell, false)
	case core.EventEvictRequested:
		s.askedToEvict(event.Request, event.Cell)
	case core.EventDurabilityChecked:
		s.savesChecked(event.Op, event.Result.IsOk(), core.EvictFailureDurability)
	case core.EventRuntimeStopped:
		s.stopped(event.Op)
	case core.EventRuntimeStopFailed:
		s.stopGivenUp(event.Op, core.EvictErrorFailed{Failure: core.EvictFailureRuntimeStop})
	case core.EventRuntimeStopCancelled:
		s.stopGivenUp(event.Op, core.EvictErrorCancelled{Cancellation: core.EvictCancellationActivity})
	case core.EventLoadSampled:
		s.measured(event.Load, event.NowMonoMs)
	case core.EventRebalance:
		s.moveSome(event.Cells)
	case core.EventOwnerReleased:
		s.releaseAnswered(event.Op, event.Result)
	case core.EventSuccessorAdopted:
		s.adoptionAnswered(event.Op, event.Result)

	case core.EventAlarmObserved:
		s.alarmSeen(event)
	case core.EventAlarmFinished:
		s.alarmRan(event)
	case core.EventWakeHint:
		s.noteFound(event.Cell, event.Scope)
	case core.EventWakeHintAt:
		s.noteFound(event.Cell, event.Scope)

	case core.EventEngineLost:
		s.engineLost(event.Cells)
	case core.EventRuntimeLost:
		s.programLost(event.Op)
	case core.EventBeginPreserve:
		s.keepRunning()
	case core.EventWorkerRequest:
		s.lend(event.Request)
	}
}
