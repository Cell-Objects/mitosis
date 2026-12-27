package cellhost

import (
	"context"
	"errors"
	"fmt"

	"github.com/Cell-Objects/mitosis-go/go/internal/actor"
	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
	"github.com/Cell-Objects/mitosis-go/go/internal/engine/conn"
	"github.com/Cell-Objects/mitosis-go/go/internal/engine/wire"
	"github.com/Cell-Objects/mitosis-go/go/internal/services/wake"
	"github.com/Cell-Objects/mitosis-go/go/internal/testhooks"
)

func (h *Host) Start(ctx context.Context, name string, epoch uint64, fresh bool) (actor.Placement, error) {
	for {
		h.mu.Lock()
		c := h.cells[name]
		if c == nil {
			h.mu.Unlock()
			break
		}
		if c.phase != phaseReleasing {
			h.mu.Unlock()
			return actor.Placement{}, fmt.Errorf("cell %s is already open at epoch %d", name, c.epoch)
		}
		h.mu.Unlock()
		select {
		case <-c.gone:
		case <-ctx.Done():
			return actor.Placement{}, context.Cause(ctx)
		}
	}
	opening, err := h.opening(ctx, name, epoch)
	if err != nil {
		return actor.Placement{}, err
	}
	node, storage := opening.Node, opening.Storage
	c := &cell{
		app: opening.App, name: name, epoch: epoch, node: node, phase: phaseOpening, alarm: wake.AlarmWithoutWake(option.None[int64]()),
		requests: map[uint64]*request{}, alarms: map[core.OpId]*request{}, gone: make(chan struct{}),
	}
	h.mu.Lock()
	if h.cells[name] != nil {
		h.mu.Unlock()
		return actor.Placement{}, fmt.Errorf("cell %s is being opened by another call", name)
	}
	h.cells[name] = c
	delete(h.finals, name)
	if f, ok := h.floors[name]; ok && f.epoch == epoch {
		c.base = f.sequence + 1
	} else {
		delete(h.floors, name)
	}
	h.mu.Unlock()
	h.opts.Notes.Opened(name, epoch)

	open := &wire.OpenCell{App: opening.App, Path: storage.Path, ReplicatedWake: storage.ReplicatedWake, SqliteVec: storage.SqliteVec, Fresh: fresh, Unreplicated: storage.Unreplicated}
	if storage.VFS != "" {
		open.Vfs = &storage.VFS
	}
	reply, left, err := replied(ctx, node.Ask(ctx, &wire.ToEngine{Cell: name, Epoch: epoch, Msg: &wire.ToEngine_OpenCell{OpenCell: open}}))
	if left {
		h.discard(c)
		return actor.Placement{}, err
	}
	if err == nil {
		if refused := h.opts.MayRun(name, node, opening.App, reply.GetOpenCellReply().GetGeneration()); refused != nil {
			h.discard(c)
			select {
			case <-c.gone:
			case <-ctx.Done():
			}
			return actor.Placement{}, refused
		}
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if err != nil {
		h.remove(c)
		return actor.Placement{}, err
	}
	if h.cells[name] != c {
		return actor.Placement{}, &LostError{Cause: conn.ErrPeerGone}
	}
	c.phase = phaseOpen
	c.placement = actor.Placement{Engine: opening.Engine, Heap: opening.Heap(reply.GetOpenCellReply().GetHeapId()), Generation: reply.GetOpenCellReply().GetGeneration()}
	return c.placement, nil
}

func (h *Host) opening(ctx context.Context, name string, epoch uint64) (Opening, error) {
	opening, err := h.opts.Resolve(ctx, name, epoch)
	if opening.Heap == nil {
		opening.Heap = core.NewHeapId
	}
	return opening, err
}

func (h *Host) discard(c *cell) {
	h.mu.Lock()
	if h.cells[c.name] != c || c.release != nil {
		h.mu.Unlock()
		return
	}
	r := &release{before: c.phase, done: make(chan struct{})}
	c.release, c.phase = r, phaseReleasing
	h.mu.Unlock()
	h.work.Go(func() {
		h.runRelease(c, r, &wire.ReleaseCell{Mode: &wire.ReleaseCell_Stop{Stop: &wire.Stop{Kind: wire.StopKind_STOP_KIND_CLOSE_IN_PLACE, PreserveLocal: true}}}, true)
	})
}

func (h *Host) Publish(ctx context.Context, name string, epoch uint64) error {
	h.mu.Lock()
	c, err := h.lookup(name, epoch)
	if err == nil {
		switch c.phase {
		case phasePublished:
			h.mu.Unlock()
			return nil
		case phaseOpen:
		case phaseOpening, phaseReleasing:
			fallthrough
		default:
			err = fmt.Errorf("%w: %s is not open", ErrNotResident, name)
		}
	}
	h.mu.Unlock()
	if err != nil {
		return err
	}
	published := func() {
		h.mu.Lock()
		defer h.mu.Unlock()
		if h.cells[name] == c && c.phase == phaseOpen {
			c.phase = phasePublished
		}
	}
	publish := &wire.ToEngine{Cell: name, Epoch: epoch, Msg: &wire.ToEngine_PublishCell{PublishCell: &wire.PublishCell{}}}
	if _, _, err := replied(ctx, c.node.AskWith(ctx, publish, conn.Options[*wire.FromEngine]{
		Late: func(o conn.Outcome[*wire.FromEngine]) {
			if conn.ErrOf(o) == nil {
				published()
			}
		},
	})); err != nil {
		return err
	}
	if !h.present(c) {
		return &LostError{Cause: conn.ErrPeerGone}
	}
	published()
	return nil
}

func (h *Host) SwapOut(ctx context.Context, name string, epoch uint64) error {
	_, err := h.release(ctx, name, epoch, &wire.ReleaseCell{Mode: &wire.ReleaseCell_Swap{Swap: &wire.Swap{}}}, false)
	return err
}

func (h *Host) Stop(ctx context.Context, name string, epoch uint64, mode actor.StopMode) (option.Opt[uint64], error) {
	stop := &wire.Stop{PreserveLocal: true}
	switch mode {
	case actor.StopEvict:
		stop.Kind = wire.StopKind_STOP_KIND_EVICT
	case actor.StopRebase:
		stop.Kind = wire.StopKind_STOP_KIND_REBASE
	case actor.StopCloseInPlace:
		stop.Kind = wire.StopKind_STOP_KIND_CLOSE_IN_PLACE
	case actor.StopDiscard:
		stop.Kind, stop.PreserveLocal = wire.StopKind_STOP_KIND_DISCARD, false
	default:
		return option.None[uint64](), fmt.Errorf("unknown stop mode %d", mode)
	}
	position, err := h.release(ctx, name, epoch, &wire.ReleaseCell{Mode: &wire.ReleaseCell_Stop{Stop: stop}}, true)
	if err == nil {
		h.mu.Lock()
		if f, ok := h.floors[name]; ok && f.epoch <= epoch && h.cells[name] == nil {
			delete(h.floors, name)
		}
		h.mu.Unlock()
	}
	return position, err
}

func (h *Host) release(ctx context.Context, name string, epoch uint64, m *wire.ReleaseCell, stop bool) (option.Opt[uint64], error) {
	none := option.None[uint64]()
	h.mu.Lock()
	if kept, ok := h.finals[name]; ok && stop && kept.epoch == epoch {
		delete(h.finals, name)
		h.mu.Unlock()
		return kept.position, nil
	}
	c := h.cells[name]
	switch {
	case c == nil || epoch < c.epoch:
		h.mu.Unlock()
		return none, nil
	case epoch > c.epoch:
		h.mu.Unlock()
		return none, fmt.Errorf("%w: %s is at %d, not %d", ErrStaleEpoch, name, c.epoch, epoch)
	}
	r := c.release
	started := r == nil
	if started {
		r = &release{stop: stop, before: c.phase, done: make(chan struct{})}
		c.release, c.phase = r, phaseReleasing
	}
	r.waiting++
	h.mu.Unlock()
	if started {
		h.work.Go(func() { h.runRelease(c, r, m, false) })
	}
	select {
	case <-r.done:
	case <-ctx.Done():
		h.mu.Lock()
		select {
		case <-r.done:
			h.mu.Unlock()
		default:
			r.waiting--
			h.mu.Unlock()
			return none, context.Cause(ctx)
		}
	}
	return r.position, r.err
}

func (h *Host) runRelease(c *cell, r *release, m *wire.ReleaseCell, discard bool) {
	finish := func(o conn.Outcome[*wire.FromEngine]) {
		h.mu.Lock()
		defer h.mu.Unlock()
		defer close(r.done)
		var failure error
		unsent := false
		switch o := o.(type) {
		case gotAnswer:
			if !discard {
				r.position = maybe(o.Reply.GetReleaseCellReply().FinalPosition)
			}
		case gotRefusal:
			if o.Err.Kind != wire.ErrorKind_ERROR_KIND_NOT_FOUND {
				failure = o.Err
			}
		case gotFailure:
			failure = o.Err
		case gotNothing:
			var invalid *conn.Refusal
			if errors.As(o.Cause, &invalid) {
				failure = invalid
			}
			over := c.node.Failed()
			if !o.Sent {
				over = c.node.Done()
			}
			select {
			case <-over:
			default:
				if unsent = !o.Sent; unsent {
					failure = o.Cause
				}
			}
		}
		if failure != nil && (!discard || unsent) {
			r.err = failure
			if h.cells[c.name] == c {
				c.release, c.phase = nil, r.before
			}
			return
		}
		stands := h.cells[c.name] == c
		h.remove(c)
		if r.stop && r.waiting == 0 && stands {
			if len(h.finals) >= maxFinals {
				for name := range h.finals {
					delete(h.finals, name)
					break
				}
			}
			h.finals[c.name] = final{epoch: c.epoch, position: r.position}
		}
	}
	message := &wire.ToEngine{Cell: c.name, Epoch: c.epoch, Msg: &wire.ToEngine_ReleaseCell{ReleaseCell: m}}
	if _, err := c.node.AskThen(context.Background(), message, finish); err != nil {
		select {
		case <-c.node.Failed():
			<-c.node.Done()
		default:
		}
		finish(gotNothing{Cause: err})
	}
}

func heard(ctx context.Context, node *conn.Node, name string, epoch uint64, op core.OpId) bool {
	held := make(chan struct{})
	go func() {
		defer close(held)
		testhooks.Pause("alarm.answered", name, func() string { return fmt.Sprintf("epoch=%d op=%d", epoch, op) })
	}()
	select {
	case <-held:
		return true
	case <-ctx.Done():
	case <-node.Failed():
	}
	return false
}

func (h *Host) FireAlarm(ctx context.Context, op core.OpId, name string, epoch uint64, scheduledMs int64) (core.AlarmFinishedOutcome, error) {
	return h.FireAlarmAfter(ctx, op, name, epoch, scheduledMs, 0)
}

func (h *Host) FireAlarmAfter(ctx context.Context, op core.OpId, name string, epoch uint64, scheduledMs int64, engineDeaths uint32) (core.AlarmFinishedOutcome, error) {
	var outcome core.AlarmFinishedOutcome
	h.mu.Lock()
	c, err := h.lookup(name, epoch)
	if err == nil && c.phase != phasePublished {
		err = fmt.Errorf("%w: %s is not published", ErrNotResident, name)
	}
	if err == nil && c.alarms[op] != nil {
		err = fmt.Errorf("alarm op %d of %s is already running", op, name)
	}
	if err != nil {
		h.mu.Unlock()
		return outcome, err
	}
	run := h.admitLocked(c, c.node, h.NextRequest())
	c.alarms[op] = run
	h.mu.Unlock()
	over := func() {
		h.mu.Lock()
		defer h.mu.Unlock()
		if c.alarms[op] == run {
			delete(c.alarms, op)
		}
	}

	sent := func(wireOp uint64) {
		h.mu.Lock()
		run.op = wireOp
		reason, aborted := run.abort.Get()
		h.mu.Unlock()
		if aborted {
			h.sendAbort(c.node, name, epoch, &wire.Abort{Target: &wire.Abort_TargetOp{TargetOp: wireOp}}, reason)
		}
	}
	fire := &wire.ToEngine{Cell: name, Epoch: epoch, ReqId: run.id, Msg: &wire.ToEngine_FireAlarm{FireAlarm: &wire.FireAlarm{ScheduledMs: scheduledMs, EngineDeaths: engineDeaths}}}
	o := c.node.AskWith(ctx, fire, conn.Options[*wire.FromEngine]{
		Sent: sent,
		Late: func(o conn.Outcome[*wire.FromEngine]) {
			over()
			h.saved(c, lateAnswer(o), "late-answer")
		},
	})
	reply, left, err := h.requestReply(ctx, ctx, run, o)
	if left {
		h.AbortAlarm(name, op, actor.CancelStopping)
	}
	if invalid := (*conn.Refusal)(nil); err != nil && (!left || errors.As(err, &invalid)) {
		over()
	}
	if err != nil {
		return outcome, err
	}
	answer := reply.GetFireAlarmReply()
	if testhooks.Enabled && !heard(ctx, c.node, name, epoch, op) {
		return outcome, ctx.Err()
	}
	over()
	err = h.awaitHolds(ctx, run, answer.GetError(), false)
	if err == nil {
		err = conn.ErrorOf(answer.GetError())
	}
	if err != nil {
		h.saved(c, answer.GetPositions(), "failed-alarm")
		return outcome, err
	}
	h.mu.Lock()
	if c := h.cells[name]; c != nil && c.epoch == epoch {
		outcome.Alarm = h.versioned(c, answer.GetAlarm())
	} else {
		outcome.Alarm = alarmOf(answer.GetAlarm(), epoch, 0)
	}
	h.mu.Unlock()
	outcome.Covered = h.covered(name, outcome.Alarm)
	outcome.Position, _ = positionsOf(answer.GetPositions())
	return outcome, nil
}

func (h *Host) StopComes(name string) {
	h.mu.Lock()
	c := h.cells[name]
	if c == nil {
		h.mu.Unlock()
		return
	}
	node, epoch := c.node, c.epoch
	h.mu.Unlock()
	h.sendAbort(node, name, epoch, &wire.Abort{}, actor.CancelStopping)
}

func (h *Host) EveryStopComes() {
	engines := map[*conn.Node]bool{}
	h.mu.Lock()
	for _, c := range h.cells {
		engines[c.node] = true
	}
	h.mu.Unlock()
	for engine := range engines {
		h.sendAbort(engine, "", 0, &wire.Abort{}, actor.CancelStopping)
	}
}

func (h *Host) AbortAlarm(name string, op core.OpId, reason actor.CancelReason) {
	h.mu.Lock()
	c := h.cells[name]
	if c == nil || c.alarms[op] == nil {
		h.mu.Unlock()
		return
	}
	run := c.alarms[op]
	run.leaving = run.leaving || reason == actor.CancelStopping
	wireOp := run.op
	if wireOp == 0 {
		run.abort = option.Some(reason)
	}
	node, epoch := c.node, c.epoch
	h.mu.Unlock()
	if wireOp != 0 {
		h.sendAbort(node, name, epoch, &wire.Abort{Target: &wire.Abort_TargetOp{TargetOp: wireOp}}, reason)
	}
}

func (h *Host) AbortRequest(id actor.ClientRequestID, reason actor.CancelReason) {
	h.mu.Lock()
	r := h.requests[uint64(id)]
	if r == nil {
		h.mu.Unlock()
		return
	}
	r.leaving = r.leaving || reason == actor.CancelStopping
	if r.unsent {
		r.abort = option.Some(reason)
		h.mu.Unlock()
		traceAbort(r, "kept", nil)
		return
	}
	node, name, epoch := r.node, "", uint64(0)
	if r.cell != nil {
		name, epoch = r.cell.name, r.cell.epoch
	}
	h.mu.Unlock()
	h.sendAbort(node, name, epoch, &wire.Abort{Target: &wire.Abort_TargetReqId{TargetReqId: uint64(id)}}, reason)
}
