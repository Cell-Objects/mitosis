package shutdown

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/parts"
)

const (
	requestPoll = 5 * time.Millisecond
	cellPoll    = 50 * time.Millisecond
	cutGrace    = 2 * time.Second
	flushGrace  = 2 * time.Second
	maxReserve  = time.Second
	reportAfter = time.Second
	reportEvery = 5 * time.Second
)

type Timing struct {
	Total      time.Duration
	TokenWait  time.Duration
	NoProgress time.Duration
}

func TimingOf(total time.Duration) Timing {
	ms := total.Milliseconds()
	return Timing{
		Total:      total,
		TokenWait:  time.Duration(ms/4*3+ms%4*3/4) * time.Millisecond,
		NoProgress: time.Duration(max(1, ms/8*5+ms%8*5/8)) * time.Millisecond,
	}
}

type Front interface {
	BeginDrain()
	EndConnections()
	InFlight() int
	Waiting() []string
	CutInFlight()
	Running() int
	Finish(ctx context.Context)
}

type Status struct {
	Occupied, Activating, Quiescing, Evicting, Releasing, Adopting uint64
	HandedOff                                                      uint64
}

type Cells interface {
	StopComes()
	ReleaseAll()
	BeginPreserve()
	Status(ctx context.Context) (Status, bool)
	State(ctx context.Context) string
}

type Behind interface {
	Leave()
	Working() int
}

type Token interface {
	Acquire(ctx context.Context) Hold
}

type Hold interface {
	RenewDue() bool
	Renew(ctx context.Context) bool
	Release(ctx context.Context)
}

var ErrDeadline = errors.New("the deadline passed before the last saves were proved")

type Durability interface {
	Quiesce(ctx context.Context) error
	Stop(ctx context.Context) bool
}

type Calls struct{ Do, Gate, Service, Queue, Asset int }

func (c Calls) total() int { return c.Do + c.Gate + c.Service + c.Queue + c.Asset }

type Plan struct {
	Timing         Timing
	Preserve       bool
	Front          Front                           `required:"the listeners: refuses new requests and lets the last ones end"`
	Cells          Cells                           `required:"the actor: gives the cells to other nodes, or keeps them"`
	Log            *slog.Logger                    `required:"the node's log"`
	Behind         Behind                          `required:"the queues' batches and waitUntil(): hands out nothing new, and counts what still runs"`
	Token          Token                           `required:"lets one node of the fleet leave at a time"`
	Calls          func() Calls                    `required:"counts the calls that are under way, which a preserve waits for"`
	Sockets        func() int                      `required:"counts the WebSockets for the line of a stop that hangs"`
	Stderr         io.Writer                       `optional:"celld's lines of a stop that hangs are not printed; the log has its own"`
	StopContainers func(ctx context.Context)       `optional:"no container is stopped: true until containers are served"`
	AwaitFrames    func(ctx context.Context) error `required:"waits for the WebSocket frames whose saves are not proved yet"`
	Durability     Durability                      `required:"proves that the last saves are safe"`
	PrepareReload  func(ctx context.Context) error `optional:"the next process recovers normally: there is no clean reload yet"`
}

type Result struct {
	Drained  bool
	Quiesced bool
}

type run struct {
	Plan
	process, handoff context.Context
	began, report    time.Time
}

func (p Plan) Run() Result {
	if err := parts.Check(p); err != nil {
		p.Log.Error("the stop goes on without a part it needs", "event", "shutdown_parts_missing", logline.Error(err))
	}
	process, cancel := context.WithTimeout(context.Background(), p.Timing.Total)
	defer cancel()
	reserve := time.Duration(0)
	if !p.Preserve && p.Token != nil && p.Timing.TokenWait > 0 {
		reserve = min(p.Timing.Total/10, maxReserve)
	}
	handoff, cancelHandoff := context.WithTimeout(process, p.Timing.Total-reserve)
	defer cancelHandoff()
	began := time.Now()
	r := &run{Plan: p, process: process, handoff: handoff, began: began, report: began.Add(reportAfter)}

	p.Front.BeginDrain()
	if p.Behind != nil {
		p.Behind.Leave()
	}
	var hold Hold
	if p.Preserve {
		p.Front.EndConnections()
		p.Cells.BeginPreserve()
	} else {
		hold = r.quietRequests()
		p.Cells.StopComes()
		p.Cells.ReleaseAll()
	}
	drained := r.drainCells(&hold)
	if hold != nil {
		hold.Release(process)
	}
	if !drained {
		r.reportStall()
	}
	r.stopContainers(process)
	return Result{Drained: drained, Quiesced: r.finish(drained)}
}

func (r *run) quietRequests() Hold {
	token := make(chan Hold, 1)
	if r.Token != nil && r.Timing.TokenWait > 0 {
		wait, cancel := context.WithTimeout(r.handoff, r.Timing.TokenWait)
		defer cancel()
		go func() { token <- r.Token.Acquire(wait) }()
	} else {
		token <- nil
	}
	quiet, cancel := context.WithTimeout(r.handoff, r.Timing.NoProgress)
	defer cancel()
	if !r.await(quiet, "requests", r.Front.InFlight) {
		r.Log.Warn("cut the requests that were not answered before the cell handoff",
			"event", "shutdown_requests_cut", "requests", r.Front.InFlight(), "waited_ms", r.Timing.NoProgress.Milliseconds())
		r.Cells.StopComes()
		r.Front.CutInFlight()
		unwinding, cancel := context.WithTimeout(r.handoff, cutGrace)
		defer cancel()
		if !r.await(unwinding, "requests", r.Front.InFlight) {
			r.Log.Error("requests did not stop after they were cut", "event", "shutdown_requests_stuck", "requests", r.Front.InFlight())
		}
	}
	if r.Behind != nil && !r.await(quiet, "behind", r.Behind.Working) {
		r.Log.Warn("the stop goes on without the queue batches and the waitUntil() work that are not done",
			"event", "shutdown_behind_left", "working", r.Behind.Working(), "waited_ms", r.Timing.NoProgress.Milliseconds())
	}
	return <-token
}

func (r *run) await(ctx context.Context, stage string, left func() int) bool {
	tick := time.NewTicker(requestPoll)
	defer tick.Stop()
	for left() > 0 {
		r.reportWaiting(stage, Status{}, false)
		select {
		case <-tick.C:
		case <-ctx.Done():
			return false
		}
	}
	return true
}

func (r *run) reportWaiting(stage string, status Status, known bool) {
	now := time.Now()
	if now.Before(r.report) {
		return
	}
	r.report = now.Add(reportEvery)
	record := []any{"event", "shutdown_waiting", "stage", stage, "preserve", r.Preserve,
		"waited_ms", now.Sub(r.began).Milliseconds(), "requests", r.Front.InFlight(), "waiting", r.Front.Waiting(),
		"running", r.Front.Running()}
	if calls, counted := r.busy(); counted {
		record = append(record, "busy", calls)
	}
	if known {
		record = append(record, "status", status)
	}
	r.Log.Info("the stop waits", record...)
}

func (r *run) busy() (calls int, known bool) {
	if r.Calls == nil {
		return 0, false
	}
	return r.Calls().total(), true
}

func (r *run) drainCells(hold *Hold) bool {
	stall := time.NewTimer(r.Timing.NoProgress)
	defer stall.Stop()
	tick := time.NewTicker(cellPoll)
	defer tick.Stop()
	handedOff := uint64(0)
	reaped := false
	for {
		ctx, cancel := context.WithTimeout(r.handoff, cellPoll)
		status, known := r.Cells.Status(ctx)
		cancel()
		if known && status.HandedOff > handedOff {
			handedOff = status.HandedOff
			stall.Reset(r.Timing.NoProgress)
		}
		if *hold != nil && (*hold).RenewDue() && !(*hold).Renew(r.handoff) {
			*hold = nil
		}
		settled := known && status.Activating == 0 && status.Evicting == 0
		if r.Preserve {
			calls, counted := r.busy()
			quiet := counted && calls == 0 && r.Front.InFlight() == 0
			if settled && quiet && r.Front.Running() == 0 {
				return true
			}
			if settled && quiet && !reaped {
				reaped = true
				r.stopContainers(r.handoff)
				continue
			}
		} else if settled && status.Occupied+status.Quiescing+status.Releasing+status.Adopting == 0 {
			return true
		}
		r.reportWaiting("cells", status, known)
		select {
		case <-tick.C:
		case <-stall.C:
			return false
		case <-r.handoff.Done():
			return false
		}
	}
}

func (r *run) stopContainers(ctx context.Context) {
	if r.StopContainers != nil && ctx.Err() == nil {
		r.StopContainers(ctx)
	}
}

func (r *run) reportStall() {
	ctx, cancel := context.WithTimeout(r.process, cellPoll)
	defer cancel()
	drainMs := r.Timing.NoProgress.Milliseconds()
	if r.Preserve {
		if r.Stderr != nil && r.Calls != nil && r.Sockets != nil {
			calls, sockets := r.Calls(), r.Sockets()
			_, _ = fmt.Fprintf(r.Stderr, "cellobjects preserve drain reached its %dms deadline: connections=%d do_calls=%d "+
				"gate_calls=%d service_calls=%d queue_calls=%d asset_calls=%d websockets=%d\n",
				drainMs, max(r.Front.Running()-sockets, 0), calls.Do, calls.Gate, calls.Service, calls.Queue, calls.Asset, sockets)
		}
		return
	}
	status, known := r.Cells.Status(ctx)
	state := r.Cells.State(ctx)
	head := []any{"event", "shutdown_handoff_stalled", "drain_ms", drainMs, "shutdown_total_ms", r.Timing.Total.Milliseconds(),
		"process_deadline_fired", r.handoff.Err() != nil}
	if !known {
		r.Log.Error("the shutdown handoff made no observable progress because the core status was unavailable",
			append(head, "drain_state", state)...)
		return
	}
	r.Log.Error("the shutdown handoff made no progress", append(head,
		"occupied", status.Occupied, "activating", status.Activating, "quiescing", status.Quiescing, "evicting", status.Evicting,
		"releasing", status.Releasing, "adopting", status.Adopting, "handed_off", status.HandedOff, "drain_state", state)...)
}

func (r *run) finish(drained bool) (quiesced bool) {
	if r.AwaitFrames != nil {
		ctx, cancel := context.WithTimeout(r.process, flushGrace)
		if r.AwaitFrames(ctx) != nil && r.process.Err() == nil {
			r.Log.Warn("WebSocket frames still held at the flush grace were dropped", "event", "shutdown_frame_flush_cut",
				"grace_ms", flushGrace.Milliseconds())
		}
		cancel()
	}
	ctx, cancel := context.WithTimeout(r.process, min(flushGrace, time.Duration(r.Timing.NoProgress.Milliseconds()/4)*time.Millisecond))
	r.Front.Finish(ctx)
	cancel()

	if r.Durability == nil {
		return false
	}
	err := r.Durability.Quiesce(r.process)
	quiesced = err == nil
	switch {
	case quiesced:
	case errors.Is(err, ErrDeadline):
		r.Log.Error("durability quiesce exceeded the process deadline", "event", "shutdown_durability_deadline")
		r.stderr("cellobjects durability quiesce exceeded the process deadline")
	default:
		r.Log.Error("the stop can't say that the last saves are safe", "event", "shutdown_durability_unknown", logline.Error(err))
	}
	if quiesced && drained && r.Preserve && r.PrepareReload != nil {
		if err := r.PrepareReload(r.process); err != nil {
			r.Log.Warn("local reload preparation failed; the next process recovers normally", "event", "clean_reload_abandoned", logline.Error(err))
		}
	}
	if !r.Durability.Stop(r.process) {
		r.Log.Error("local durability shutdown exceeded the process deadline", "event", "shutdown_durability_deadline")
		r.stderr("cellobjects local durability shutdown exceeded the process deadline")
	}
	return quiesced
}

func (r *run) stderr(line string) {
	if r.Stderr != nil {
		_, _ = fmt.Fprintln(r.Stderr, line)
	}
}
