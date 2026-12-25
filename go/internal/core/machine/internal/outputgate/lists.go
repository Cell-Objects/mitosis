package outputgate

import (
	"fmt"
	"maps"

	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/ordered"
)

type lists struct {
	room ordered.OrderedMap[core.OpId, core.CellId]
	held map[core.RequestId]map[core.Channel]core.OpId
	runs map[core.OpId]core.OpId
}

func newLists() lists {
	return lists{held: map[core.RequestId]map[core.Channel]core.OpId{}, runs: map[core.OpId]core.OpId{}}
}

func (l *lists) add(id core.CellId, op core.OpId, b barrier) {
	l.room.Set(op, id)
	switch opener := b.opener.(type) {
	case alarmEnd:
		l.runs[opener.run] = op
	case answer:
	}
	for _, a := range b.answers() {
		l.addAnswer(op, a)
	}
}

func (l *lists) addAnswer(op core.OpId, a answer) {
	if l.held[a.request] == nil {
		l.held[a.request] = make(map[core.Channel]core.OpId)
	}
	l.held[a.request][a.channel] = op
}

func (l *lists) remove(op core.OpId, b barrier) {
	l.room.Delete(op)
	switch opener := b.opener.(type) {
	case alarmEnd:
		delete(l.runs, opener.run)
	case answer:
	}
	for _, a := range b.answers() {
		delete(l.held[a.request], a.channel)
		if len(l.held[a.request]) == 0 {
			delete(l.held, a.request)
		}
	}
}

func (l *lists) clone() lists {
	copied := lists{room: l.room.Clone(nil), held: map[core.RequestId]map[core.Channel]core.OpId{}, runs: maps.Clone(l.runs)}
	for request, channels := range l.held {
		copied.held[request] = maps.Clone(channels)
	}
	return copied
}

func (g *Gate) CheckDerived() []string {
	var wrong []string
	say := func(format string, args ...any) { wrong = append(wrong, fmt.Sprintf(format, args...)) }

	rooms := map[core.OpId]core.CellId{}
	held := map[answer]core.OpId{}
	runs := map[core.OpId]core.OpId{}
	for id, r := range g.rooms {
		if r.id != id {
			say("the record of room %s is filed under %s", r.id, id)
		}
		if r.waits.Len() == 0 && r.proven.IsNone() && r.saving.IsNone() {
			say("room %s has a record with nothing in it", id)
		}
		if p, ok := r.proven.Get(); ok && (p.of.room != id || p.of.epoch != r.epoch) {
			say("room %s at epoch %d has a proof of %v", id, r.epoch, p.of)
		}
		if s, ok := r.saving.Get(); ok {
			rooms[s.op] = id
		}
		for op, b := range r.waits.Range() {
			rooms[op] = id
			if end, ok := b.opener.(alarmEnd); ok {
				if other, twice := runs[end.run]; twice {
					say("alarm run %d ends behind %d and behind %d", end.run, other, op)
				}
				runs[end.run] = op
			} else if a, ok := b.opener.(answer); ok {
				b.behind = append([]answer{a}, b.behind...)
			}
			for _, a := range b.behind {
				if other, twice := held[a]; twice {
					say("request %d is held on %s by %d and by %d", a.request, a.channel, other, op)
				}
				held[a] = op
			}
		}
	}

	listed := map[core.OpId]core.CellId{}
	for op, id := range g.lists.room.Range() {
		listed[op] = id
	}
	if !maps.Equal(listed, rooms) {
		say("the questions by operation are %v, the records say %v", listed, rooms)
	}
	flat := map[answer]core.OpId{}
	for request, channels := range g.lists.held {
		if len(channels) == 0 {
			say("request %d has an empty list", request)
		}
		for channel, op := range channels {
			flat[answer{request: request, channel: channel}] = op
		}
	}
	if !maps.Equal(flat, held) {
		say("the held answers are %v, the records say %v", flat, held)
	}
	if !maps.Equal(g.lists.runs, runs) {
		say("the waiting alarm ends are %v, the records say %v", g.lists.runs, runs)
	}
	return wrong
}
