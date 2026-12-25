package outputgate

import (
	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
)

func (g *Gate) AlarmRan(op core.OpId, end core.EventAlarmFinished, firing option.Opt[core.OpId]) []Step {
	if _, waits := g.lists.runs[end.Op]; waits || firing != option.Some(end.Op) {
		return nil
	}
	outcome, ok := end.Result.Get()
	if !ok {
		return []Step{AlarmFailed{Run: end.Op, Room: end.Cell, Epoch: end.Epoch}}
	}
	position, saved := outcome.Position.Get()
	if !saved {
		return []Step{AlarmDone{Run: end.Op, Room: end.Cell, Epoch: end.Epoch, Alarm: outcome.Alarm, Covered: outcome.Covered}}
	}
	r, steps := g.at(end.Cell, end.Epoch)
	return append(steps, g.wait(op, r, position, alarmEnd{run: end.Op, alarm: outcome.Alarm, covered: outcome.Covered})...)
}

func (b barrier) done(r *room) []Step {
	switch end := b.opener.(type) {
	case alarmEnd:
		return []Step{AlarmDone{Run: end.run, Room: r.id, Epoch: r.epoch, Alarm: end.alarm, Covered: end.covered}}
	case answer:
	}
	return nil
}

func (b barrier) failed(r *room) []Step {
	switch end := b.opener.(type) {
	case alarmEnd:
		return []Step{AlarmFailed{Run: end.run, Room: r.id, Epoch: r.epoch}}
	case answer:
	}
	return nil
}
