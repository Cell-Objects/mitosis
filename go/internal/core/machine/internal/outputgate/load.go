package outputgate

import (
	"fmt"

	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
)

func Load(facts core.Facts, ownerAsked map[core.OpId]bool) (*Gate, []string) {
	g := New()
	today := readToday(facts)
	for id, p := range today.proven {
		r, _ := g.at(id, p.epoch)
		g.prove(r, loadedProof(p))
	}
	for id, s := range today.saving {
		r, _ := g.at(id, s.about.epoch)
		g.startSaving(r, saving{op: s.op, question: loadedQuestion(s.about, ownerAsked[s.op])})
	}
	for _, b := range today.barriers {
		r, _ := g.at(b.Cell, b.Epoch)
		about := r.save(b.Position)
		loaded := barrier{question: loadedQuestion(about, ownerAsked[b.Op]), opener: loadedOpener(b)}
		for _, follower := range b.Followers {
			loaded.behind = append(loaded.behind, answer{request: follower.Request, channel: follower.Channel})
		}
		g.open(r, b.Op, loaded)
	}
	return g, today.left
}

func loadedOpener(b core.BarrierFacts) opener {
	if end, ok := b.Alarm.Get(); ok {
		return alarmEnd{run: end.Op, alarm: end.Snapshot, covered: end.Covered}
	}
	held, _ := b.Output.Get()
	return answer{request: held.Request, channel: held.Channel}
}

type today struct {
	proven   map[core.CellId]save
	saving   map[core.CellId]todaySaving
	barriers []core.BarrierFacts
	left     []string
}

type todaySaving struct {
	op    core.OpId
	about save
}

const (
	leftProven   = "a proof outlived its runtime: "
	leftBarrier  = "a question outlived its runtime: "
	leftSaving   = "a forgotten proof of saves is still listed: "
	leftAstray   = "a proof of saves is not listed for its room: "
	leftTwice    = "two answers are held on one channel: "
	leftAlarmEnd = "one alarm run ends twice: "
)

func readToday(facts core.Facts) today {
	t := today{proven: map[core.CellId]save{}, saving: map[core.CellId]todaySaving{}}
	leave := func(kind, format string, args ...any) { t.left = append(t.left, kind+fmt.Sprintf(format, args...)) }

	runs := map[core.CellId]core.Epoch{}
	wanted := map[core.OpId]save{}
	for _, c := range facts.Cells {
		epoch, running := runningAt(c.Phase)
		if running {
			runs[c.Id] = epoch
		}
		if proven, ok := c.ProvenEpoch.Get(); ok {
			position := c.ProvenPosition.UnwrapOr(0)
			if running && proven == epoch {
				t.proven[c.Id] = save{room: c.Id, epoch: epoch, position: position}
			} else {
				leave(leftProven, "room %s, epoch %d, position %d", c.Id, proven, position)
			}
		}
		if saves, ok := c.Saves.Get(); ok {
			if op, ok := saves.Proof.Get(); ok {
				about := save{room: c.Id, epoch: epoch, position: saves.Asked}
				t.saving[c.Id], wanted[op] = todaySaving{op: op, about: about}, about
			}
		}
	}
	listed := map[core.OpId]bool{}
	for _, p := range facts.Gate.SaveProofs {
		if about, ok := wanted[p.Op]; !ok {
			leave(leftSaving, "op %d, room %s, epoch %d", p.Op, p.Cell, p.Epoch)
		} else {
			listed[p.Op] = about.room == p.Cell && about.epoch == p.Epoch
		}
	}

	for _, c := range facts.Cells {
		if saving, ok := t.saving[c.Id]; ok && !listed[saving.op] {
			leave(leftAstray, "op %d, room %s, epoch %d", saving.op, c.Id, saving.about.epoch)
		}
	}

	held := map[core.HeldFacts]bool{}
	ends := map[core.OpId]bool{}
	for _, b := range facts.Gate.Barriers {
		if epoch, ok := runs[b.Cell]; !ok || epoch != b.Epoch {
			leave(leftBarrier, "op %d, room %s, epoch %d", b.Op, b.Cell, b.Epoch)
			continue
		}
		if end, ok := b.Alarm.Get(); ok {
			if ends[end.Op] {
				leave(leftAlarmEnd, "op %d, run %d", b.Op, end.Op)
				continue
			}
			ends[end.Op] = true
		}
		if first, ok := b.Output.Get(); ok {
			if held[first] {
				leave(leftTwice, "op %d, request %d, %s, with all of its barrier", b.Op, first.Request, first.Channel)
				continue
			}
			held[first] = true
		}
		behind := make([]core.HeldFacts, 0, len(b.Followers))
		for _, follower := range b.Followers {
			if held[follower] {
				leave(leftTwice, "op %d, request %d, %s", b.Op, follower.Request, follower.Channel)
				continue
			}
			held[follower] = true
			behind = append(behind, follower)
		}
		b.Followers = behind
		t.barriers = append(t.barriers, b)
	}
	return t
}

func runningAt(phase core.Phase) (core.Epoch, bool) {
	switch phase := phase.(type) {
	case core.PhaseResident:
		return phase.Epoch, true
	case core.PhaseEnsuringDurability:
		return phase.Epoch, true
	case core.PhaseInactive, core.PhaseWaitingActivation, core.PhaseReadingOwner, core.PhaseReadingNodeLease,
		core.PhaseRecoveringOwnerLog, core.PhaseWaitingOwnerLogRecovery, core.PhaseReadingCapacity,
		core.PhaseWaitingCapacity, core.PhaseAcquiring, core.PhaseReconcilingAcquire, core.PhaseRestoring,
		core.PhaseStarting, core.PhasePublishing, core.PhaseCleaning, core.PhaseDormant, core.PhaseAdopting,
		core.PhaseRemote, core.PhaseFenced:
	}
	return 0, false
}

func (g *Gate) Same(facts core.Facts) []string {
	var wrong []string
	say := func(format string, args ...any) { wrong = append(wrong, fmt.Sprintf(format, args...)) }
	today := readToday(facts)

	for _, c := range facts.Cells {
		var proven, theirs option.Opt[save]
		var saving, theirSaving option.Opt[todaySaving]
		if r, ok := g.rooms[c.Id]; ok {
			if p, ok := r.proven.Get(); ok {
				proven = option.Some(p.of)
			}
			if s, ok := r.saving.Get(); ok {
				saving = option.Some(todaySaving{op: s.op, about: r.save(s.question.position)})
			}
		}
		if p, ok := today.proven[c.Id]; ok {
			theirs = option.Some(p)
		}
		if s, ok := today.saving[c.Id]; ok {
			theirSaving = option.Some(s)
		}
		if proven != theirs {
			say("room %s has proven %+v, today's core %+v", c.Id, proven, theirs)
		}
		if saving != theirSaving {
			say("room %s proves its saves with %+v, today's core with %+v", c.Id, saving, theirSaving)
		}
	}

	theirs := map[core.OpId]bool{}
	for _, b := range today.barriers {
		theirs[b.Op] = true
		r, ok := g.rooms[b.Cell]
		if !ok || !r.waits.Has(b.Op) {
			say("today's core has question %d of room %s, the gate has not", b.Op, b.Cell)
			continue
		}
		mine, _ := r.waits.Get(b.Op)
		if r.epoch != b.Epoch || mine.question.position != b.Position || mine.opener != loadedOpener(b) {
			say("question %d is %+v at epoch %d, in today's core %+v", b.Op, mine, r.epoch, b)
		}
		same := len(mine.behind) == len(b.Followers)
		for i := 0; same && i < len(b.Followers); i++ {
			same = mine.behind[i] == answer{request: b.Followers[i].Request, channel: b.Followers[i].Channel}
		}
		if !same {
			say("behind question %d queue %v, in today's core %v", b.Op, mine.behind, b.Followers)
		}
	}
	for id, r := range g.rooms {
		for op := range r.waits.Range() {
			if !theirs[op] {
				say("the gate has question %d of room %s, today's core has not", op, id)
			}
		}
	}
	known := 0
	for _, c := range facts.Cells {
		if _, ok := g.rooms[c.Id]; ok {
			known++
		}
	}
	if len(g.rooms) != known {
		say("the gate has %d rooms, of which today's core knows %d", len(g.rooms), known)
	}
	return wrong
}
