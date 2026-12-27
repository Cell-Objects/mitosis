package actor

import (
	"context"
	"log/slog"
	"maps"
	"reflect"
	"slices"
	"sync/atomic"

	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/arith"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/machine"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/ordered"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/recording"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/parts"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/pressure"
	"github.com/Cell-Objects/mitosis-go/go/internal/services/wake"
	"github.com/Cell-Objects/mitosis-go/go/internal/trace"
	"github.com/Cell-Objects/mitosis-go/go/internal/workflows"
)

const DefaultOperationDeadlineMs uint64 = 15_000

type Options struct {
	DedicatedGenerations bool
	Node                 string
	Region               string
	Config               core.Config
	Lease                core.NodeLeaseSpec

	OperationDeadlineMs  uint64
	HandlerBudgetMs      uint64
	AlarmRunMs           uint64
	BucketCeilingMs      uint64
	AlarmDeathPauseMaxMs uint64
	LeaseTTLMs           uint64
	FirstSample          HostSample

	Env         Env          `required:"the clock and the timers every deadline is judged by"`
	IDs         IDs          `required:"numbers the operations, so that an answer finds its question"`
	Engine      Engine       `required:"runs the cells and reports that one stopped"`
	Replica     Replica      `required:"proves, restores and closes a cell's saves"`
	Ownership   Ownership    `required:"reads and writes who owns a cell"`
	NodeLease   NodeLease    `required:"holds this node's lease, which every claim rests on"`
	LogRecovery LogRecovery  `required:"uploads a dead owner's confirmed saves before its cell is taken"`
	Peers       Peers        `required:"offers a released cell to another node"`
	Wake        Wake         `required:"keeps the bucket's wake entry of a cell's alarm"`
	Alarms      Alarms       `required:"says which alarm a cell holds, and whether its entry is in the bucket"`
	Sockets     Sockets      `required:"closes the WebSockets of a cell whose frames can't be proved or that left"`
	Load        LoadBoard    `required:"publishes this node's load in its lease"`
	DrainPins   *DrainPins   `optional:"the actor makes its own"`
	AlarmLedger *AlarmLedger `optional:"the actor makes its own, which logs no summary"`

	Halt func(code int32, reason string) `required:"ends a node that lost its lease: it may serve nothing more"`
	Log  *slog.Logger

	AfterEvent      func(event core.Event, effects []core.Effect, state *machine.Machine) `optional:"nobody watches the core: only the simulator does"`
	Recorder        *recording.Recorder                                                   `optional:"nothing is recorded unless CELLOBJECTS_CORE_RECORDING_DIR names a folder"`
	FailPublishOnce bool
}

type Input interface{ isInput() }

type InputMessage struct{ Message Message }

type InputCompleted struct{ Completed Completed }

type InputTimer struct{ Arm TimerArm }

func (InputMessage) isInput()   {}
func (InputCompleted) isInput() {}
func (InputTimer) isInput()     {}

type Output struct {
	Jobs   []Job
	Timers []TimerArm
}

type heldKey struct {
	request uint64
	channel core.Channel
}

type handoffAccept struct {
	cell   string
	accept HandoffAccept
}

type Actor struct {
	opts  Options
	state *machine.Machine
	log   *slog.Logger
	out   Output

	pending          map[uint64]Reply[RouteResult]
	requestCells     map[uint64]string
	alarmShown       map[string]bool
	handoffAccepts   ordered.OrderedMap[uint64, handoffAccept]
	pendingEvictions map[uint64]Reply[EvictResult]
	held             map[heldKey]Reply[GateResult]
	wsGates          map[string]*wsGate
	wsHeld           map[heldKey]string

	abandons  map[core.OpId]*EvictionAbandon
	directory *handoffDirectory

	routes       map[string]*routeTiming
	handoffs     map[string]*handoffTiming
	phaseOps     map[core.OpId]handoffStep
	published    map[string]struct{}
	engines      map[string]string
	lostEngines  map[string]struct{}
	starts       map[string]core.OpId
	proofWatches map[string]proofWatch
	owedProofs   map[string]owedProof
	proofSeq     uint64
	lostRuns     map[string]*lostRun
	publishes    uint64
	stops        uint64

	workflows workflows.LastUses

	sample           HostSample
	loggedShedReason string
	timers           timerSlots
	started          bool
	preserving       bool
	failPublish      bool
	halted           bool
	lostReason       string
	refusedAfterHalt uint64
	socketsRefused   uint64
	socketsLoggedMs  uint64
	socketsLogged    bool
}

func New(opts Options) *Actor {
	parts.Must(opts)
	opts = tracePorts(opts)
	if opts.Log == nil {
		opts.Log = slog.New(slog.DiscardHandler)
	}
	if opts.DrainPins == nil {
		opts.DrainPins = NewDrainPins(opts.Env)
	}
	if opts.AlarmLedger == nil {
		opts.AlarmLedger = NewAlarmLedger(opts.Env, opts.Log, 0)
	}
	opts.OperationDeadlineMs = max(opts.OperationDeadlineMs, 1)
	state := machine.New(opts.Node, opts.Config)
	if opts.DedicatedGenerations {
		state.EnableDedicatedGenerations()
	}
	return &Actor{
		opts:             opts,
		state:            state,
		log:              opts.Log,
		pending:          map[uint64]Reply[RouteResult]{},
		requestCells:     map[uint64]string{},
		pendingEvictions: map[uint64]Reply[EvictResult]{},
		held:             map[heldKey]Reply[GateResult]{},
		wsGates:          map[string]*wsGate{},
		wsHeld:           map[heldKey]string{},
		abandons:         map[core.OpId]*EvictionAbandon{},
		directory:        &handoffDirectory{mu: opts.Env.NewMutex()},
		routes:           map[string]*routeTiming{},
		handoffs:         map[string]*handoffTiming{},
		phaseOps:         map[core.OpId]handoffStep{},
		published:        map[string]struct{}{},
		engines:          map[string]string{},
		lostEngines:      map[string]struct{}{},
		starts:           map[string]core.OpId{},
		proofWatches:     map[string]proofWatch{},
		owedProofs:       map[string]owedProof{},
		lostRuns:         map[string]*lostRun{},
		failPublish:      opts.FailPublishOnce,
	}
}

func (a *Actor) wallMs() uint64 { return a.opts.Env.WallMs() }
func (a *Actor) monoMs() uint64 { return a.opts.Env.MonoMs() }

func (a *Actor) Start() Output {
	if a.started {
		panic("actor: Start called twice")
	}
	a.started = true
	a.sampleLoad(a.opts.FirstSample)
	a.drive(core.EventStartNodeLease{NowMs: a.wallMs(), NowMonoMs: a.monoMs(), Spec: a.opts.Lease})
	return a.take()
}

func (a *Actor) Step(input Input) Output {
	if !a.started {
		panic("actor: Step before Start")
	}
	switch input := input.(type) {
	case InputMessage:
		a.handle(input.Message)
	case InputCompleted:
		a.complete(input.Completed)
	case InputTimer:
		a.timerFired(input.Arm)
	default:
		panic("actor: unknown Input")
	}
	a.letWorkflowsLeave()
	return a.take()
}

func (a *Actor) take() Output {
	out := a.out
	a.out = Output{}
	return out
}

func (a *Actor) complete(done Completed) {
	if done.timing.cell != "" {
		a.recordTiming(done.timing)
	}
	if done.published.cell != "" && a.publishing(done.published) {
		a.markPublished(done.published.cell, done.published.epoch)
	}
	placed := false
	if op, found := a.starts[done.started.cell]; found && op == done.started.op {
		delete(a.starts, done.started.cell)
		if placed = done.started.engine != ""; placed {
			a.engines[done.started.cell] = done.started.engine
			a.workflows.Note(done.started.cell, a.monoMs())
		} else {
			delete(a.engines, done.started.cell)
		}
	}
	if done.watched.cell != "" {
		a.proofDone(done.watched)
	}
	if done.owed.cell != "" {
		a.owedProofs[done.owed.cell] = done.owed
	}
	if run, ended := done.Event.(core.EventAlarmFinished); ended {
		a.workflows.Note(run.Cell, run.NowMonoMs)
	}
	if done.lost != nil {
		a.loseRun(done.lost)
	}
	if ended := done.endedRun; ended != nil && a.lostRuns[ended.cell] == ended {
		delete(a.lostRuns, ended.cell)
	}
	if done.Event != nil {
		a.drive(done.Event)
	}
	if _, lost := a.lostEngines[done.started.engine]; lost && placed {
		a.loseCells([]string{done.started.cell})
	}
	if done.timing.cell != "" {
		a.observeCapacityWait(done.timing.cell)
	}
}

func (a *Actor) publishing(done publication) bool {
	phase, _ := a.state.Phase(done.cell)
	waiting, ok := phase.(core.PhasePublishing)
	return ok && waiting.Op == done.op
}

func (a *Actor) timerFired(arm TimerArm) {
	fired := a.timers.fire(arm)
	if trace.Actor.On() {
		now := a.monoMs()
		decide(context.Background(), "timer", slog.String("timer", reflect.TypeOf(arm.Timer).Name()), slog.Any("arm", arm),
			slog.Bool("stale", !fired), slog.Uint64("late_ms", arith.SatSubU64(now, arm.AtMonoMs)))
	}
	if !fired {
		return
	}
	if _, alarm := arm.Timer.(core.TimerCellAlarm); alarm && a.preserving {
		return
	}
	a.drive(core.EventTimerFired{Timer: arm.Timer, NowMs: a.wallMs(), NowMonoMs: a.monoMs()})
}

func (a *Actor) drive(first core.Event) {
	events := []core.Event{first}
	for len(events) > 0 {
		event := events[0]
		events = events[1:]
		a.closeHandoffStep(event)
		switch stopped := event.(type) {
		case core.EventRuntimeStopped:
			delete(a.abandons, stopped.Op)
		case core.EventRuntimeStopFailed:
			delete(a.abandons, stopped.Op)
		case core.EventRuntimeStopCancelled:
			delete(a.abandons, stopped.Op)
		case core.EventRuntimeLost:
			delete(a.abandons, stopped.Op)
		case core.EventStartNodeLease, core.EventEngineLost, core.EventSelfNodeLeaseRead,
			core.EventNodeLeaseCasCompleted, core.EventLocalCellsRead, core.EventTimerFired, core.EventRequest,
			core.EventRequestAt, core.EventCapacityRequestAt, core.EventHandoffRequestAt, core.EventWebSocketRequestAt,
			core.EventGateRequestAt, core.EventWorkerRequest, core.EventBeginPreserve, core.EventCancel,
			core.EventActivityFinished, core.EventOutput, core.EventOutputAt, core.EventDurableReached,
			core.EventOwnershipVerified, core.EventWebSocketOpened, core.EventWebSocketClosed, core.EventAlarmObserved,
			core.EventAlarmFinished, core.EventWakeHint, core.EventWakeHintAt, core.EventOwnerRead,
			core.EventNodeLogRecovered, core.EventNudgeNodeLease, core.EventNodeLeaseRead, core.EventCapacityPeersRead,
			core.EventOwnerCasCompleted, core.EventOwnerReleased, core.EventSuccessorAdopted,
			core.EventRestoreCompleted, core.EventRuntimeStarted, core.EventGenerationChanged, core.EventPublished,
			core.EventDurabilityChecked, core.EventEvict, core.EventEvictRequested, core.EventLoadSampled,
			core.EventInvalidateRemote, core.EventFleetLeasesSampled, core.EventNodeFenced, core.EventReleaseAll,
			core.EventRebalance,
			core.EventSaved:
		}
		effects := a.onEvent(event)
		a.carryOut(effects, &events)
		a.settleHandoffAccepts()
		if a.opts.AfterEvent != nil {
			a.opts.AfterEvent(event, effects, a.state)
		}
	}
}

func (a *Actor) settleHandoffAccepts() {
	if a.handoffAccepts.Len() == 0 {
		return
	}
	for _, request := range a.handoffAccepts.Keys() {
		waiting, _ := a.handoffAccepts.Get(request)
		epoch, ok := a.state.AcceptedEpoch(waiting.cell)
		if !ok || epoch <= waiting.accept.ReleasedEpoch {
			continue
		}
		a.handoffAccepts.Delete(request)
		waiting.accept.Reply.Send(core.AdoptedCell{
			Node:         a.opts.Node,
			Addr:         a.opts.Lease.Addr,
			Epoch:        epoch,
			PeerProtocol: a.opts.Lease.PeerProtocol,
		})
	}
}

func (a *Actor) sampleLoad(sample HostSample) {
	a.sample = sample
	occupied := a.state.Occupied()
	load := pressure.Load{
		ResidentCells:          occupied,
		RssBytes:               sample.RssBytes,
		InUseBytes:             sample.InUseBytes,
		CgroupWorkingSetBytes:  sample.CgroupWorkingSetBytes,
		CgroupCurrentBytes:     sample.CgroupCurrentBytes,
		ContainerReservedBytes: sample.ContainerReservedBytes,
	}
	a.drive(core.EventLoadSampled{Load: load, NowMonoMs: a.monoMs()})
	if reason, _ := a.state.ShedReason(); reason != a.loggedShedReason {
		a.loggedShedReason = reason
		heaps := map[core.HeapId]struct{}{}
		for _, heap := range a.state.ResidentIsolates() {
			heaps[heap] = struct{}{}
		}
		attrs := []any{
			"reason", reason, "rss_bytes", load.RssBytes, "in_use_bytes", load.InUseBytes,
			"cgroup_working_set_bytes", load.CgroupWorkingSetBytes.Value,
			"cgroup_current_bytes", load.CgroupCurrentBytes.Value, "heaps", len(heaps),
		}
		switch reason {
		case "":
			a.log.Info("no longer shedding")
		case pressure.ShedRssHard:
			a.log.Warn("shedding on the absolute memory cap", attrs...)
		default:
			a.log.Info("shedding", attrs...)
		}
	}
	a.storeLoad(occupied)
}

func (a *Actor) storeLoad(occupied uint) {
	a.opts.Load.Store(NodeLoad{
		Sample:             a.sample,
		OwnedCells:         a.state.OwnedCells(),
		OwnershipConfirmed: a.state.OwnershipConfirmed(),
		ResidentCells:      occupied,
		HostWebsockets:     a.state.HostWebsockets(),
		Pressured:          a.state.Shedding(),
		MemoryHeadroom:     a.state.MemoryHeadroom(),
		Restoring:          uint64(a.state.ActivationBacklog()),
		Draining:           a.state.Draining(),
	})
}

func (a *Actor) handle(message Message) {
	switch m := message.(type) {
	case MsgBeginPreserve:
		a.preserving = true
		a.drive(core.EventBeginPreserve{})
	case MsgRequest:
		a.handleRequest(m)
	case MsgCancelRoute:
		delete(a.pending, m.Request)
		a.opts.DrainPins.Unpin(m.Request)
		a.handoffAccepts.Delete(m.Request)
		if cell, ok := a.requestCells[m.Request]; ok {
			delete(a.requestCells, m.Request)
			a.finishRoute(cell, "cancelled", "caller_disconnected", "", 0)
		}
		a.drive(core.EventCancel{Request: m.Request})
	case MsgReleaseAll:
		a.drive(core.EventReleaseAll{})
	case MsgRebalance:
		if !a.preserving {
			a.drive(core.EventRebalance{Cells: m.Cells})
		}
	case MsgFleetLeasesSampled:
		a.drive(core.EventFleetLeasesSampled{IssuedMonoMs: m.IssuedMonoMs, ReceivedMs: m.ReceivedMs, Peers: m.Peers})
	case MsgGenerationChanged:
		a.drive(core.EventGenerationChanged{
			Generation:   m.Generation,
			NowMonoMs:    a.monoMs(),
			MaxAgeMs:     m.MaxAgeMs,
			EagerClasses: m.EagerClasses,
		})
	case MsgDrained:
		m.Reply.Send(a.drainStatus())
	case MsgResidentEpoch:
		epoch := option.None[uint64]()
		phase, _ := a.state.Phase(m.Cell)
		switch phase := phase.(type) {
		case core.PhaseResident:
			epoch = option.Some(phase.Epoch)
		case core.PhaseEnsuringDurability:
			epoch = option.Some(phase.Epoch)
		case nil, core.PhaseInactive, core.PhaseWaitingActivation, core.PhaseReadingOwner, core.PhaseReadingNodeLease,
			core.PhaseRecoveringOwnerLog, core.PhaseWaitingOwnerLogRecovery, core.PhaseReadingCapacity,
			core.PhaseWaitingCapacity, core.PhaseAcquiring, core.PhaseReconcilingAcquire, core.PhaseRestoring,
			core.PhaseStarting, core.PhasePublishing, core.PhaseCleaning, core.PhaseDormant, core.PhaseAdopting,
			core.PhaseRemote, core.PhaseFenced:
		}
		m.Reply.Send(epoch)
	case MsgSampleLoad:
		if a.preserving {
			a.sample = m.Sample
			a.storeLoad(a.state.Occupied())
			return
		}
		a.sampleLoad(m.Sample)
	case MsgOutput:
		key := heldKey{request: m.Request, channel: m.Ticket.Channel}
		if displaced, ok := a.held[key]; ok {
			displaced.Send(option.Err[option.Unit](core.RequestErrorNodeFenced))
		}
		a.held[key] = m.Reply
		a.driveOutput(m.Request, m.Ticket)
	case MsgWsOutput:
		a.handleWsOutput(m)
	case MsgActivityFinished:
		a.drive(a.alarmObserved(m.Cell, m.Alarm, m.AlarmCovered))
		a.drive(core.EventActivityFinished{Request: m.Request})
	case MsgWebSocketOpened:
		a.drive(core.EventWebSocketOpened{Cell: m.Cell, Websocket: m.Websocket, Kind: m.Kind})
		m.Reply.Send(a.state.HoldsWebsocket(m.Cell, m.Websocket))
	case MsgWebSocketClosed:
		a.drive(core.EventWebSocketClosed{Cell: m.Cell, Websocket: m.Websocket})
	case MsgAlarmObserved:
		a.drive(a.alarmObserved(m.Cell, m.Alarm, m.Covered))
	case MsgSaved:
		a.drive(core.EventSaved{Cell: m.Cell, Epoch: m.Epoch, Position: m.Position})
	case MsgNudgeNodeLease:
		a.drive(core.EventNudgeNodeLease{NowMs: a.wallMs(), NowMonoMs: a.monoMs()})
	case MsgWakeHint:
		if !a.preserving {
			a.drive(core.EventWakeHintAt{Cell: m.Cell, EntryMs: m.EntryMs, Scope: m.Scope, NowMonoMs: a.monoMs()})
		}
	case MsgEvict:
		if a.preserving {
			m.Reply.Send(option.Err[core.EvictSuccess](core.EvictError(core.EvictErrorRefused{Refusal: core.EvictRefusalNodeUnavailable})))
			return
		}
		request := a.opts.IDs.NextRequest()
		a.pendingEvictions[request] = m.Reply
		a.drive(core.EventEvictRequested{Request: request, Cell: m.Cell, NowMonoMs: a.monoMs()})
	case MsgInvalidateRemote:
		a.drive(core.EventInvalidateRemote{Cell: m.Cell, Node: m.Node, Epoch: m.Epoch})
		m.Reply.Send(option.Unit{})
	case MsgSnapshot:
		m.Reply.Send(a.snapshot())
	case MsgHealth:
		m.Reply.Send(a.state.ReadyToServeAt(a.wallMs(), a.monoMs()))
	case MsgPresence:
		presence := a.state.PresenceSnapshot()
		presence.Serving = a.state.ReadyToServeAt(a.wallMs(), a.monoMs())
		m.Reply.Send(presence)
	case MsgEngineLost:
		a.engineLost(m)
	default:
		panic("actor: unknown Message")
	}
}

func (a *Actor) engineLost(m MsgEngineLost) {
	if m.Engine == "" {
		a.log.Error("SELF-FENCE: a cell engine is gone and was not named", "event", "engine_lost_fence", "reason", m.Reason)
		a.lostReason = "engine lost: " + m.Reason
		a.drive(core.EventNodeFenced{})
		return
	}
	a.lostEngines[m.Engine] = struct{}{}
	a.proofsLost(m.Engine)
	var cells []string
	for cell, engine := range a.engines {
		if engine == m.Engine {
			cells = append(cells, cell)
		}
	}
	slices.Sort(cells)
	if trace.Actor.On() {
		decide(context.Background(), "engine_lost", slog.String("engine", m.Engine), slog.String("reason", m.Reason), slog.Any("cells", cells))
	}
	a.log.Warn("a cell engine is gone; its cells lose their runtime", "event", "engine_lost",
		"engine", m.Engine, "reason", m.Reason, "cells", len(cells))
	a.loseCells(cells)
}

func (a *Actor) loseCells(cells []string) {
	for _, cell := range cells {
		delete(a.engines, cell)
		delete(a.published, cell)
		a.opts.AlarmLedger.EngineLost(cell)
		a.unwatchProof(cell)
		delete(a.owedProofs, cell)
	}
	if len(cells) > 0 && !a.halted {
		a.drive(core.EventEngineLost{Cells: cells})
	}
}

func (a *Actor) handleRequest(m MsgRequest) {
	if a.preserving {
		m.Reply.Send(option.Err[Routed](core.RequestErrorNodeFenced))
		return
	}
	a.pending[m.Request] = m.Reply
	accept, handoff := m.HandoffAccept.Get()
	if handoff {
		a.handoffAccepts.Set(m.Request, handoffAccept{cell: m.Cell, accept: accept})
	}
	a.beginRouteIfCold(m.Cell)
	a.requestCells[m.Request] = m.Cell
	nowMs, nowMonoMs := a.wallMs(), a.monoMs()
	a.workflows.Note(m.Cell, nowMonoMs)
	var event core.Event
	switch work := m.ResidentWork.(type) {
	case WorkWebSocket:
		event = core.EventWebSocketRequestAt{Request: m.Request, Cell: m.Cell, Websocket: work.Websocket, NowMs: nowMs, NowMonoMs: nowMonoMs}
	case WorkOutputGate:
		event = core.EventGateRequestAt{Request: m.Request, Cell: m.Cell, NowMonoMs: nowMonoMs}
	default:
		switch {
		case handoff:
			event = core.EventHandoffRequestAt{Request: m.Request, Cell: m.Cell, NowMs: nowMs, NowMonoMs: nowMonoMs}
		case m.CapacityHandoff:
			event = core.EventCapacityRequestAt{Request: m.Request, Cell: m.Cell, NowMonoMs: nowMonoMs}
		default:
			event = core.EventRequestAt{Request: m.Request, Cell: m.Cell, NowMonoMs: nowMonoMs}
		}
	}
	a.drive(event)
	a.observeCapacityWait(m.Cell)
}

func (a *Actor) driveOutput(request uint64, ticket GateTicket) {
	a.drive(core.EventOutputAt{
		Request:   request,
		Channel:   ticket.Channel,
		Position:  ticket.Position,
		Observed:  ticket.Observed,
		Epoch:     ticket.Epoch,
		NowMonoMs: a.monoMs(),
	})
}

func (a *Actor) alarmObserved(cell string, alarm wake.AlarmSnapshot, covered bool) core.Event {
	return core.EventAlarmObserved{Cell: cell, Alarm: alarm, Covered: covered, NowMs: a.wallMs(), NowMonoMs: a.monoMs()}
}

func (a *Actor) observeAlarm(cell string) (alarm wake.AlarmSnapshot, covered bool) {
	return observeAlarm(a.opts.Alarms, cell)
}

func observeAlarm(alarms Alarms, cell string) (alarm wake.AlarmSnapshot, covered bool) {
	alarms.WithAlarm(cell, func(a wake.AlarmSnapshot, c bool) { alarm, covered = a, c })
	return alarm, covered
}

func (a *Actor) drainStatus() DrainStatus {
	return DrainStatus{
		Occupied:   a.state.Occupied(),
		Activating: a.state.Activating(),
		Quiescing:  a.state.Quiescing(),
		Evicting:   a.state.Evicting(),
		Releasing:  a.state.Releasing(),
		Adopting:   a.state.Adopting(),
		HandedOff:  a.state.HandedOff(),
	}
}

func (a *Actor) Close() {
	fenced := core.RequestErrorNodeFenced
	for _, request := range slices.Sorted(maps.Keys(a.pending)) {
		a.pending[request].Send(option.Err[Routed](fenced))
	}
	for _, reply := range a.held {
		reply.Send(option.Err[option.Unit](fenced))
	}
	for _, reply := range a.pendingEvictions {
		reply.Send(option.Err[core.EvictSuccess](core.EvictError(core.EvictErrorFailed{Failure: core.EvictFailureReplyLost})))
	}
	for _, cell := range slices.Sorted(maps.Keys(a.wsGates)) {
		a.breakWsGate(cell)
	}
	a.pending, a.held, a.pendingEvictions = nil, nil, nil
	a.handoffAccepts = ordered.OrderedMap[uint64, handoffAccept]{}
}

type Outstanding struct{ Routes, Outputs, Evictions, WsBatches, HandoffAccepts, Timers, EvictionSignals int }

func (a *Actor) Outstanding() Outstanding {
	return Outstanding{
		Routes: len(a.pending), Outputs: len(a.held), Evictions: len(a.pendingEvictions),
		WsBatches: len(a.wsHeld), HandoffAccepts: a.handoffAccepts.Len(),
		Timers: len(a.timers.armed), EvictionSignals: len(a.abandons),
	}
}

func (a *Actor) State() *machine.Machine { return a.state }

func (a *Actor) RefusedAfterHalt() uint64 { return a.refusedAfterHalt }

type EvictionAbandon struct{ requested atomic.Bool }

func (s *EvictionAbandon) Request() { s.requested.Store(true) }

func (s *EvictionAbandon) Requested() bool { return s != nil && s.requested.Load() }

func elapsedUs(fromMs, toMs uint64) uint64 {
	return arith.SatMulU64(arith.SatSubU64(toMs, fromMs), 1_000)
}
