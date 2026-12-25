package cells

import (
	"iter"

	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/ordered"
)

type LiveKind uint8

const (
	RegularSocket LiveKind = iota
	OutboundSocket
)

func (k LiveKind) kind() core.WebSocketKind {
	switch k {
	case RegularSocket:
		return core.WebSocketKindRegular
	case OutboundSocket:
		return core.WebSocketKindOutbound
	}
	panic("cells: unknown LiveKind")
}

type LiveSockets struct {
	kinds    ordered.OrderedMap[core.WebSocketId, LiveKind]
	outbound int
}

func (l LiveSockets) Len() int { return l.kinds.Len() }

func (l LiveSockets) Outbound() int { return l.outbound }

func (l LiveSockets) All() iter.Seq2[core.WebSocketId, LiveKind] { return l.kinds.Range() }

func (l LiveSockets) Has(id core.WebSocketId) bool { return l.kinds.Has(id) }

func (l *LiveSockets) put(id core.WebSocketId, kind LiveKind) {
	l.remove(id)
	l.kinds.Set(id, kind)
	if kind == OutboundSocket {
		l.outbound++
	}
}

func (l *LiveSockets) remove(id core.WebSocketId) {
	if kind, held := l.kinds.Delete(id); held && kind == OutboundSocket {
		l.outbound--
	}
}

func (l LiveSockets) clone() LiveSockets {
	l.kinds = l.kinds.Clone(nil)
	return l
}

type AsleepSockets struct {
	ids ordered.OrderedSet[core.WebSocketId]
}

func (a AsleepSockets) Len() int { return a.ids.Len() }

func (a AsleepSockets) All() iter.Seq[core.WebSocketId] { return a.ids.Range() }

func (a AsleepSockets) Has(id core.WebSocketId) bool { return a.ids.Has(id) }

func (a AsleepSockets) clone() AsleepSockets { return AsleepSockets{ids: a.ids.Clone()} }

type Opened interface{ isOpened() }

type (
	Kept struct {
		CallsOffEviction bool
	}
	NotRunning  struct{}
	UnknownRoom struct{}
)

func (Kept) isOpened()        {}
func (NotRunning) isOpened()  {}
func (UnknownRoom) isOpened() {}

func (t *Table) OpenSocket(id core.CellId, socket core.WebSocketId, kind core.WebSocketKind) Opened {
	switch kind {
	case core.WebSocketKindRegular:
		return t.openLive(id, socket, RegularSocket)
	case core.WebSocketKindOutbound:
		return t.openLive(id, socket, OutboundSocket)
	case core.WebSocketKindHibernatable:
		return t.openAsleep(id, socket)
	}
	panic("cells: unknown WebSocketKind")
}

func (t *Table) openLive(id core.CellId, socket core.WebSocketId, kind LiveKind) Opened {
	room, known := t.Room(id)
	if !known {
		return UnknownRoom{}
	}
	now, runs := running(room.Phase)
	if !runs {
		return NotRunning{}
	}
	was := room.keys(id)
	room.Asleep.ids.Delete(socket)
	now.Live.put(socket, kind)
	room.Phase = withRunning(room.Phase, now)
	t.write(id, was, room)
	_, leaving := room.Phase.(EnsuringDurability)
	return Kept{CallsOffEviction: leaving}
}

func (t *Table) openAsleep(id core.CellId, socket core.WebSocketId) Opened {
	room, known := t.Room(id)
	if !known {
		return UnknownRoom{}
	}
	switch room.Phase.(type) {
	case Fenced, Remote, HandingOff, Adopting:
		return NotRunning{}
	case Inactive, WaitingActivation, ReadingOwner, ReadingNodeLease, RecoveringOwnerLog, WaitingOwnerLogRecovery,
		ReadingCapacity, WaitingCapacity, Acquiring, ReconcilingAcquire, Restoring, Starting, Publishing, Resident,
		Quiescing, Swapping, EnsuringDurability, Cleaning, Dormant:
	}
	was := room.keys(id)
	if now, runs := running(room.Phase); runs {
		now.Live.remove(socket)
		room.Phase = withRunning(room.Phase, now)
	}
	room.Asleep.ids.Insert(socket)
	t.write(id, was, room)
	return Kept{}
}

func (t *Table) CloseSocket(id core.CellId, socket core.WebSocketId) bool {
	room, _ := t.Room(id)
	was := room.keys(id)
	now, runs := running(room.Phase)
	if !room.Asleep.Has(socket) && !now.Live.Has(socket) {
		return false
	}
	room.Asleep.ids.Delete(socket)
	if runs {
		now.Live.remove(socket)
		room.Phase = withRunning(room.Phase, now)
	}
	t.write(id, was, room)
	return true
}
