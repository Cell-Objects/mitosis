package requests

import (
	"fmt"
	"slices"

	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
)

func Load(facts core.Facts) (t *Table, leftover []string) {
	t = New()
	today := facts.Requests
	for _, waits := range today.Waiting {
		want := AnyPlace
		switch {
		case slices.Contains(today.Handoff, waits.Request):
			want = OwnerOnly
		case slices.Contains(today.Capacity, waits.Request):
			want = PlaceHere
		}
		t.write(waits.Request, option.Some(Request{Room: waits.Cell, Stage: Waiting{For: want}}))
	}
	for _, active := range today.Active {
		if _, waits := t.records[active.Request]; waits {
			continue
		}
		work := Ordinary
		if slices.Contains(today.AdmittedGates, active.Request) {
			work = GatePass
		}
		var stage Stage = Running{As: work}
		if slices.Contains(today.GatePinned, active.Request) {
			stage = Finished{As: work}
		}
		t.write(active.Request, option.Some(Request{Room: active.Cell, Stage: stage}))
	}
	return t, differences(said(facts), t.says())
}

func (t *Table) Same(facts core.Facts) []string {
	today, _ := Load(facts)
	return differences(today.says(), t.says())
}

func differences(today, mine map[string]bool) []string {
	var different []string
	for sentence := range today {
		if !mine[sentence] {
			different = append(different, "only today's core: "+sentence)
		}
	}
	for sentence := range mine {
		if !today[sentence] {
			different = append(different, "only the new table: "+sentence)
		}
	}
	slices.Sort(different)
	return different
}

const (
	waitsFor     = "request %d waits for %q"
	inRecordOf   = "request %d waits in the record of %q"
	isInside     = "request %d is inside %q"
	isGatePass   = "request %d is a gate pass"
	isHeldBack   = "request %d has finished, with an answer held back"
	wantsPlace   = "request %d wants a place here"
	wantsOwner   = "request %d wants a new owner only"
	countInside  = "%d are inside %q"
	countOfGates = "%d gate passes are inside %q"
)

func said(facts core.Facts) map[string]bool {
	today, all := facts.Requests, map[string]bool{}
	for _, r := range today.Waiting {
		all[fmt.Sprintf(waitsFor, r.Request, r.Cell)] = true
	}
	for _, cell := range facts.Cells {
		for _, id := range cell.Requests {
			all[fmt.Sprintf(inRecordOf, id, cell.Id)] = true
		}
	}
	for _, r := range today.Active {
		all[fmt.Sprintf(isInside, r.Request, r.Cell)] = true
	}
	for _, list := range []struct {
		sentence string
		ids      []core.RequestId
	}{
		{isGatePass, today.AdmittedGates}, {isHeldBack, today.GatePinned},
		{wantsPlace, today.Capacity}, {wantsOwner, today.Handoff},
	} {
		for _, id := range list.ids {
			all[fmt.Sprintf(list.sentence, id)] = true
		}
	}
	for _, room := range today.ActiveOfCell {
		all[fmt.Sprintf(countInside, room.Count, room.Id)] = true
	}
	for _, room := range today.GatesOfCell {
		all[fmt.Sprintf(countOfGates, room.Count, room.Id)] = true
	}
	return all
}

func (t *Table) says() map[string]bool {
	all := map[string]bool{}
	say := func(sentence string, values ...any) { all[fmt.Sprintf(sentence, values...)] = true }
	inside := func(id core.RequestId, room core.CellId, work Work) {
		say(isInside, id, room)
		if work == GatePass {
			say(isGatePass, id)
		}
	}
	for id, request := range t.records {
		switch stage := request.Stage.(type) {
		case Waiting:
			say(waitsFor, id, request.Room)
			switch stage.For {
			case AnyPlace:
			case PlaceHere:
				say(wantsPlace, id)
			case OwnerOnly:
				say(wantsPlace, id)
				say(wantsOwner, id)
			}
		case Running:
			inside(id, request.Room, stage.As)
		case Finished:
			inside(id, request.Room, stage.As)
			say(isHeldBack, id)
		}
	}
	for room, l := range t.rooms {
		for id := range l.waiting.Range() {
			say(inRecordOf, id, room)
		}
		if n := l.inside.Len(); n != 0 {
			say(countInside, n, room)
		}
		if l.gatePasses != 0 {
			say(countOfGates, l.gatePasses, room)
		}
	}
	return all
}
