package cellhost

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
	"github.com/Cell-Objects/mitosis-go/go/internal/engine/conn"
	"github.com/Cell-Objects/mitosis-go/go/internal/engine/wire"
	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
	"github.com/Cell-Objects/mitosis-go/go/internal/services/wake"
)

func alarmOf(a *wire.AlarmSnapshot, epoch, base uint64) wake.AlarmSnapshot {
	at := option.None[int64]()
	if a != nil && a.AtMs != nil {
		at = option.Some(max(*a.AtMs, 0))
	}
	source := a.GetSource()
	if source == nil {
		return wake.AlarmWithoutWake(at)
	}
	return wake.AlarmCommitted(at, wake.AlarmSource{
		ID:       wake.PublicationId{Epoch: epoch, Sequence: base + source.GetPosition()},
		Position: source.GetPosition(),
	})
}

type floor struct{ epoch, sequence uint64 }

func (h *Host) versioned(c *cell, a *wire.AlarmSnapshot) wake.AlarmSnapshot {
	alarm := alarmOf(a, c.epoch, c.base)
	if source, ok := alarm.Source(); ok {
		f := h.floors[c.name]
		if f.epoch != c.epoch {
			f = floor{epoch: c.epoch}
		}
		h.floors[c.name] = floor{epoch: c.epoch, sequence: max(f.sequence, source.ID.Sequence)}
	}
	return alarm
}

func (h *Host) covered(cell string, alarm wake.AlarmSnapshot) bool {
	at, armed := alarm.AtMs()
	return armed && h.opts.Notes.Covered(cell, at)
}

func (h *Host) WithAlarm(cell string, fn func(alarm wake.AlarmSnapshot, covered bool)) {
	h.mu.Lock()
	defer h.mu.Unlock()
	alarm := wake.AlarmWithoutWake(option.None[int64]())
	if c := h.cells[cell]; c != nil {
		alarm = c.alarm
	}
	fn(alarm, h.covered(cell, alarm))
}

func (h *Host) Coverage(cell string) (alarm wake.AlarmSnapshot, covered, open bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	c := h.cells[cell]
	if c == nil {
		return wake.AlarmWithoutWake(option.None[int64]()), false, false
	}
	return c.alarm, h.covered(cell, c.alarm), true
}

func (h *Host) alarmMoved(node *conn.Node, m *wire.FromEngine) {
	under := func(report func(wake.AlarmSnapshot, bool)) {
		h.mu.Lock()
		defer h.mu.Unlock()
		c := h.cells[m.GetCell()]
		if c == nil || c.node != node || c.epoch != m.GetEpoch() {
			h.dropped.Add(1)
			traceAlarm(m, "dropped", alarmOf(m.GetAlarmMoved().GetAlarm(), m.GetEpoch(), 0))
			return
		}
		alarm := h.versioned(c, m.GetAlarmMoved().GetAlarm())
		if older(alarm, c.alarm) {
			h.dropped.Add(1)
			traceAlarm(m, "stale", alarm)
			return
		}
		before, wasSet := c.alarm.AtMs()
		at, set := alarm.AtMs()
		changed := set != wasSet || at != before || !sameVersion(alarm, c.alarm)
		c.alarm = alarm
		if set != wasSet || at != before {
			h.opts.Notes.Moved(c.name, at, set)
		}
		if report != nil && changed {
			traceAlarm(m, "reported", alarm)
			report(alarm, h.covered(c.name, alarm))
		} else {
			traceAlarm(m, "unchanged", alarm)
		}
	}
	if h.opts.Reporter.ReportAlarm(m.GetCell(), under) != nil {
		under(nil)
	}
}

func older(alarm, cached wake.AlarmSnapshot) bool {
	next, versioned := alarm.Source()
	held, holds := cached.Source()
	return versioned && holds && next.ID.Compare(held.ID) < 0
}

func sameVersion(a, b wake.AlarmSnapshot) bool {
	x, xok := a.Source()
	y, yok := b.Source()
	return xok == yok && (!xok || x.ID == y.ID)
}

func (h *Host) ConfirmCovered(cell string) {
	why := "actor_stopped"
	var alarm wake.AlarmSnapshot
	_ = h.opts.Reporter.ReportAlarm(cell, func(report func(wake.AlarmSnapshot, bool)) {
		h.mu.Lock()
		defer h.mu.Unlock()
		c := h.cells[cell]
		if c == nil {
			why = "not_open"
			return
		}
		alarm = c.alarm
		_, armed := alarm.AtMs()
		_, versioned := alarm.Source()
		switch {
		case !armed:
			why = "not_armed"
		case !versioned:
			why = "unversioned"
		case !h.covered(cell, alarm):
			why = "not_covered"
		default:
			why = ""
			report(alarm, true)
		}
	})
	traceConfirm(cell, alarm, why)
}

func (h *Host) armWake(node *conn.Node, m *wire.FromEngine) {
	at, armed := alarmOf(m.GetArmWake().GetAlarm(), m.GetEpoch(), 0).AtMs()
	h.mu.Lock()
	c := h.cells[m.GetCell()]
	if c == nil || c.node != node || c.epoch != m.GetEpoch() {
		h.mu.Unlock()
		h.dropped.Add(1)
		traceArm(m, "dropped")
		return
	}
	if !armed || h.opts.Notes.Covered(c.name, at) {
		h.mu.Unlock()
		traceArm(m, "covered")
		return
	}
	c.arms = append(c.arms, at)
	h.mu.Unlock()
	traceArm(m, "held")
	h.work.Go(func() { _ = h.opts.Notes.Gate(context.Background(), m.GetCell(), at) })
}

func (h *Host) gate(ctx context.Context, c *cell) error {
	h.mu.Lock()
	at, armed := c.alarm.AtMs()
	for _, arm := range c.arms {
		if !armed || arm < at {
			at, armed = arm, true
		}
	}
	h.mu.Unlock()
	if !armed {
		return nil
	}
	if err := h.opts.Notes.Gate(ctx, c.name, at); err != nil {
		return err
	}
	h.mu.Lock()
	c.arms = slices.DeleteFunc(c.arms, func(arm int64) bool { return arm >= at })
	h.mu.Unlock()
	return nil
}

func (h *Host) InvalidArm(node *conn.Node, m *wire.FromEngine, why error) {
	hold := func(context.Context) error { return why }
	h.mu.Lock()
	defer h.mu.Unlock()
	asker, named := h.requests[m.GetReqId()], h.cells[m.GetCell()]
	if asker != nil && (asker.cell == nil || asker.node != node) {
		asker = nil
	}
	if named != nil && named.node != node {
		named = nil
	}
	for _, r := range h.requests {
		if r.cell == nil || r.node != node {
			continue
		}
		switch {
		case r == asker,
			named != nil && r.cell == named && (asker == nil || asker.cell != named),
			named == nil && asker == nil:
			r.holds = append(r.holds, hold)
		}
	}
}

type NoteError struct {
	Err     error
	Handler error
}

func (e *NoteError) Error() string {
	if e.Handler != nil {
		return "alarm note not written either: " + e.Err.Error()
	}
	return "alarm note not written: " + e.Err.Error()
}

func (e *NoteError) Unwrap() error { return e.Err }

func (h *Host) awaitHolds(ctx context.Context, r *request, handler *wire.Error, tells bool) error {
	h.mu.Lock()
	holds := r.holds
	r.holds = nil
	h.mu.Unlock()
	if c := r.cell; c != nil && tells {
		holds = append(holds, func(ctx context.Context) error { return h.gate(ctx, c) })
	} else if c != nil {
		if err := h.gate(ctx, c); err != nil {
			h.log.Warn("the note of the alarm an alarm run left was not written; the alarm stays uncovered until it is",
				"event", "alarm_note_unwritten", "cell", c.name, logline.Error(err))
		}
	}
	for _, wait := range holds {
		if err := wait(ctx); err != nil {
			traceHolds(r, len(holds), err)
			failed := &NoteError{Err: err, Handler: conn.ErrorOf(handler)}
			if failed.Handler != nil {
				handlerError := failed.Handler.Error()
				var peer *conn.PeerError
				if errors.As(failed.Handler, &peer) {
					handlerError = peer.Words()
				}
				h.log.Error("", "event", "alarm_note_failed_after_handler_error",
					"handler_error", logline.Display(handlerError), "gate_error", err)
			}
			return failed
		}
	}
	traceHolds(r, len(holds), nil)
	return nil
}

func (h *Host) AlarmGate(ctx context.Context, cell string) error {
	h.mu.Lock()
	c := h.cells[cell]
	h.mu.Unlock()
	if c == nil {
		return nil
	}
	if err := h.gate(ctx, c); err != nil {
		return &NoteError{Err: err}
	}
	return nil
}

func (h *Host) AlarmAt(cell string) (atMs int64, armed bool, epoch, position uint64, open bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	c := h.cells[cell]
	if c == nil || c.phase != phaseOpen && c.phase != phasePublished {
		return 0, false, 0, 0, false
	}
	atMs, armed = c.alarm.AtMs()
	source, _ := c.alarm.Source()
	return atMs, armed, c.epoch, source.Position, true
}

func (h *Host) OpenCells() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	var open []string
	for name, c := range h.cells {
		if c.phase == phaseOpen || c.phase == phasePublished {
			open = append(open, name)
		}
	}
	slices.Sort(open)
	return open
}

func (h *Host) ProveAlarm(ctx context.Context, cell string, epoch, position uint64) (uint64, error) {
	h.mu.Lock()
	c, err := h.lookup(cell, epoch)
	h.mu.Unlock()
	if err != nil {
		return 0, err
	}
	durable, err := h.opts.Prove(ctx, cell, epoch, position)
	if err != nil {
		return 0, err
	}
	if !h.present(c) {
		return 0, fmt.Errorf("%w: %s stopped during the proof", ErrNotResident, cell)
	}
	return durable, nil
}
