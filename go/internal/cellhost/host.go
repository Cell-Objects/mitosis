package cellhost

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"

	"github.com/Cell-Objects/mitosis-go/go/internal/actor"
	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/engine/conn"
	"github.com/Cell-Objects/mitosis-go/go/internal/engine/wire"
	policyline "github.com/Cell-Objects/mitosis-go/go/internal/policy/line"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/parts"
	"github.com/Cell-Objects/mitosis-go/go/internal/services/wake"
	wstunnel "github.com/Cell-Objects/mitosis-go/go/internal/websockets/tunnel"
)

type Storage struct {
	Path           string
	VFS            string
	ReplicatedWake bool
	SqliteVec      bool
	Unreplicated   bool
}

type AlarmReporter interface {
	ReportAlarm(cell string, under func(report func(alarm wake.AlarmSnapshot, covered bool))) error
}

type Opening struct {
	App     string
	Node    *conn.Node `required:"the engine connection the cell starts on"`
	Engine  string
	Storage Storage
	Heap    func(uint64) core.HeapId `optional:"the engine's own heap ids are the node's: right while one engine process runs at a time"`
}

func PlaceAndStorage(place func(ctx context.Context, cell string) (*conn.Node, error), storage func(cell string, epoch uint64) (Storage, error)) func(context.Context, string, uint64) (Opening, error) {
	return func(ctx context.Context, cell string, epoch uint64) (Opening, error) {
		stored, err := storage(cell, epoch)
		if err != nil {
			return Opening{}, err
		}
		node, err := place(ctx, cell)
		return Opening{Node: node, Storage: stored}, err
	}
}

type Notes interface {
	Covered(cell string, atMs int64) bool
	Gate(ctx context.Context, cell string, atMs int64) error
	Opened(cell string, epoch uint64)
	Moved(cell string, atMs int64, armed bool)
}

type Options struct {
	Resolve     func(ctx context.Context, cell string, epoch uint64) (Opening, error)          `required:"picks the engine a cell starts on, and says where its restored database is"`
	MayRun      func(cell string, node *conn.Node, app string, generation uint64) error        `required:"keeps an object from the code of a script that did not make it"`
	Reporter    AlarmReporter                                                                  `required:"tells the actor each alarm an engine reports"`
	Saved       func(cell string, epoch, position uint64)                                      `optional:"such a save is proven only when the cell next answers or leaves, as on celld"`
	Notes       Notes                                                                          `required:"says whether an alarm has its note, and writes the note an answer waits for"`
	Prove       func(ctx context.Context, cell string, epoch, position uint64) (uint64, error) `required:"waits until the saves behind an alarm are safe"`
	Gate        func(ctx context.Context, cell string, ticket actor.GateTicket) error          `required:"holds a piece of a response until the saves it reveals are safe"`
	Announced   func(id uint64, cell string) (hibernatable, ok bool)                           `required:"says whether a cell really accepted the WebSocket it answers with"`
	NextRequest func() uint64                                                                  `optional:"the host numbers requests itself: right for one host in a node"`
	Parking     *wstunnel.Parking                                                              `optional:"a request may not take a socket of another node"`
	Log         *slog.Logger
}

type Host struct {
	opts Options
	log  *slog.Logger
	ids  atomic.Uint64

	mu       sync.Mutex
	cells    map[string]*cell
	requests map[uint64]*request
	given    map[uint64]*givenSockets
	finals   map[string]final
	routes   map[Kind]route
	floors   map[string]floor

	work sync.WaitGroup

	refused, dropped atomic.Uint64
}

func New(options Options) *Host {
	parts.Must(options)
	log := options.Log
	if log == nil {
		log = slog.Default()
	}
	return &Host{
		opts: options, log: log,
		cells: map[string]*cell{}, requests: map[uint64]*request{}, given: map[uint64]*givenSockets{}, finals: map[string]final{}, routes: make(map[Kind]route), floors: map[string]floor{},
	}
}

var (
	_ actor.Engine = (*Host)(nil)
	_ actor.Alarms = (*Host)(nil)
)

func (h *Host) NextRequest() uint64 {
	if h.opts.NextRequest != nil {
		return h.opts.NextRequest()
	}
	return h.ids.Add(1)
}

func (h *Host) Close() { h.work.Wait() }

func (h *Host) Resident(cell string) bool {
	if cell == "" {
		return true
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.cells[cell] != nil
}

func (h *Host) Busy(node *conn.Node) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, c := range h.cells {
		if c.node == node {
			return true
		}
	}
	for _, r := range h.requests {
		if r.node == node {
			return true
		}
	}
	return false
}

type Stats struct {
	Cells, Requests  int
	Workers          int
	Behind           int
	Refused, Dropped uint64
}

func (h *Host) Stats() Stats {
	h.mu.Lock()
	defer h.mu.Unlock()
	workers, behind := 0, 0
	for _, r := range h.requests {
		if r.cell == nil {
			workers++
		}
		if r.answered && !r.leaving {
			behind++
		}
	}
	return Stats{Cells: len(h.cells), Requests: len(h.requests), Workers: workers, Behind: behind, Refused: h.refused.Load(), Dropped: h.dropped.Load()}
}

func (h *Host) Lost(node *conn.Node, cause error) (cells, requests int) {
	h.mu.Lock()
	for _, c := range h.cells {
		if c.node == node {
			h.remove(c)
			cells++
		}
	}
	for _, r := range h.requests {
		if r.node == node {
			h.dropLocked(r)
			requests++
		}
	}
	h.mu.Unlock()
	traceLost(cells, requests, cause)
	return cells, requests
}

func (h *Host) Ended(node *conn.Node, owner conn.Owner) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if r := h.requests[owner.ReqID]; r != nil && r.node == node {
		h.dropLocked(r)
	}
}

type (
	gotAnswer  = conn.Answered[*wire.FromEngine]
	gotRefusal = conn.Refused[*wire.FromEngine]
	gotFailure = conn.Failed[*wire.FromEngine]
	gotNothing = conn.Unknown[*wire.FromEngine]
)

func replied(ctx context.Context, o conn.Outcome[*wire.FromEngine]) (reply *wire.FromEngine, left bool, err error) {
	switch o := o.(type) {
	case gotAnswer:
		return o.Reply, false, nil
	case gotRefusal:
		return nil, false, o.Err
	case gotFailure:
		return nil, false, o.Err
	case gotNothing:
		return nothing(ctx, o)
	}
	return nil, false, conn.ErrOf(o)
}

func (h *Host) requestReply(ctx, waiting context.Context, r *request, o conn.Outcome[*wire.FromEngine]) (reply *wire.FromEngine, left bool, err error) {
	switch o := o.(type) {
	case gotAnswer:
		return o.Reply, false, nil
	case gotRefusal:
		return o.Reply, false, nil
	case gotFailure:
		return o.Reply, false, nil
	case gotNothing:
		if o.Sent {
			return nothing(ctx, o)
		}
		h.drop(r)
		return nothing(waiting, o)
	}
	return nil, false, conn.ErrOf(o)
}

func nothing(ctx context.Context, o gotNothing) (reply *wire.FromEngine, left bool, err error) {
	var (
		abandoned *conn.AbandonedError
		invalid   *conn.Refusal
		never     actor.NotRunError
	)
	switch {
	case !o.Sent && errors.As(o.Cause, &never):
		return nil, false, never
	case errors.As(o.Cause, &abandoned), !o.Sent && ctx.Err() != nil:
		return nil, o.Sent, context.Cause(ctx)
	case errors.As(o.Cause, &invalid):
		return nil, true, invalid
	}
	return nil, false, &LostError{Cause: o.Cause}
}

func abortReason(reason actor.CancelReason) (wire.AbortReason, bool) {
	return AbortReasonOf(EndOf(reason))
}

func EndOf(reason actor.CancelReason) policyline.End {
	switch reason {
	case actor.CancelAborted:
		return policyline.CallerGone{How: policyline.Aborted}
	case actor.CancelStopping:
		return policyline.NodeStops{}
	case actor.CancelDisconnected:
	}
	return policyline.CallerGone{How: policyline.HungUp}
}

func AbortReasonOf(end policyline.End) (reason wire.AbortReason, deliver bool) {
	switch end := end.(type) {
	case policyline.CallerGone:
		if end.How == policyline.Aborted {
			return wire.AbortReason_ABORT_REASON_CALLER_ABORTED, true
		}
	case policyline.NodeStops:
		return wire.AbortReason_ABORT_REASON_SHUTTING_DOWN, true
	case policyline.PeerHungUp, policyline.LineDead, policyline.OwnLimit:
	}
	return wire.AbortReason_ABORT_REASON_DISCONNECTED, false
}

func streamCode(reason actor.CancelReason) wire.StreamCode {
	switch reason {
	case actor.CancelAborted:
		return wire.StreamCode_STREAM_CODE_CANCELLED
	case actor.CancelStopping:
		return wire.StreamCode_STREAM_CODE_SHUTTING_DOWN
	case actor.CancelDisconnected:
		return wire.StreamCode_STREAM_CODE_DISCONNECTED
	}
	return wire.StreamCode_STREAM_CODE_DISCONNECTED
}

func reasonOf(ctx context.Context) actor.CancelReason {
	if reason := actor.ReasonOf(ctx); reason != 0 {
		return reason
	}
	return actor.CancelDisconnected
}

func (h *Host) sendAbort(node *conn.Node, cell string, epoch uint64, abort *wire.Abort, reason actor.CancelReason) {
	abort.Reason, abort.DeliverToHandler = abortReason(reason)
	abort.End = policyline.Name(EndOf(reason))
	_ = node.Send(context.Background(), &wire.ToEngine{Cell: cell, Epoch: epoch, Msg: &wire.ToEngine_Abort{Abort: abort}})
}
