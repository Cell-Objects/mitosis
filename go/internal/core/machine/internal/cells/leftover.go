package cells

import (
	"fmt"
	"slices"

	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
)

type Leftover struct {
	Room  core.CellId
	Row   Row
	Words string
}

type Row string

const (
	Unlisted        Row = "not on the list"
	AfterFence      Row = "a mark after the fence"
	LostConfirm     Row = "a question after a restart that was given up"
	OldRebalance    Row = "the target of an eviction that is over"
	OldWatch        Row = "the timer of a wait that is over"
	OldDebt         Row = "a debt that the next claim decides anew"
	OldRecoveries   Row = "failed recoveries of a cold start that is over"
	OldHeap         Row = "the heap of a program that is gone"
	OldVersion      Row = "the version of a program that is gone"
	OldCut          Row = "a cut for a swap that has stopped the program"
	DeadSocket      Row = "a live WebSocket without a program"
	DeadAlarmRun    Row = "an alarm that runs in a room that does not"
	NotLostHere     Row = "lost here, although the record named somebody else"
	NobodyWaits     Row = "an operation that nobody waits for"
	NobodyFindsRoom Row = "an operation whose answer finds nobody"
	FiresAfterCut   Row = "an alarm that starts after what ran was cut for a swap"
	OwnRoom         Row = "a room whose record names this node is not known to be its own"
)

func clean(facts core.Facts) (core.Facts, []Leftover) {
	c := cleaner{node: facts.Node}
	facts.Cells = slices.Clone(facts.Cells)
	for i := range facts.Cells {
		c.room(&facts.Cells[i])
	}
	c.lists(&facts)
	return facts, c.found
}

type cleaner struct {
	node  core.NodeId
	found []Leftover
}

func drop[T comparable](c *cleaner, room core.CellId, row Row, name string, mark *T) {
	var none T
	if *mark == none {
		return
	}
	c.found = append(c.found, Leftover{Room: room, Row: row, Words: fmt.Sprintf("%s is %v", name, *mark)})
	*mark = none
}

func (c *cleaner) room(room *core.CellFacts) {
	id := room.Id
	if _, fenced := room.Phase.(core.PhaseFenced); fenced {
		drop(c, id, AfterFence, "confirming", &room.Confirming)
		drop(c, id, AfterFence, "handoff", &room.Handoff)
		drop(c, id, AfterFence, "resumeDemand", &room.ResumeDemand)
		drop(c, id, AfterFence, "restoreOwed", &room.RestoreOwed)
		drop(c, id, AfterFence, "ownerLogRecoveryAttempts", &room.OwnerLogRecoveryAttempts)
		drop(c, id, AfterFence, "evictRebalance", &room.EvictRebalance)
	}
	if !readsOwnerToday(room.Phase) {
		drop(c, id, LostConfirm, "confirming", &room.Confirming)
	}
	if !evictsToday(room.Phase) {
		drop(c, id, OldRebalance, "evictRebalance", &room.EvictRebalance)
	}
	claim, claims := claimToday(*room)
	if !waitsToday(room.Phase) {
		drop(c, id, OldWatch, "queuedGeneration", &room.QueuedGeneration)
	}
	if onRoadToday(room.Phase) && room.WaitingForRestore.IsNone() {
		drop(c, id, OldDebt, "restoreOwed", &room.RestoreOwed)
	} else {
		drop(c, id, OldRecoveries, "ownerLogRecoveryAttempts", &room.OwnerLogRecoveryAttempts)
	}
	if _, inactive := room.Phase.(core.PhaseInactive); inactive {
		drop(c, id, OldDebt, "restoreOwed", &room.RestoreOwed)
	}
	if !hasProgramToday(room.Phase) {
		drop(c, id, OldHeap, "isolate", &room.Isolate)
		drop(c, id, OldVersion, "generation", &room.Generation)
	}
	if _, resident := room.Phase.(core.PhaseResident); !resident {
		drop(c, id, OldCut, "swapCancelled", &room.SwapCancelled)
		drop(c, id, DeadAlarmRun, "firing", &room.Firing)
	}
	if !answersToday(room.Phase) {
		room.Websockets = slices.DeleteFunc(slices.Clone(room.Websockets), func(socket core.SocketFacts) bool {
			if socket.Kind == core.WebSocketKindHibernatable {
				return false
			}
			drop(c, id, DeadSocket, "websocket", &socket)
			return true
		})
	}
	if claims && claim.Prior != option.Some(c.node) {
		drop(c, id, NotLostHere, "lostHere", &room.LostHere)
	}
}

func (c *cleaner) lists(facts *core.Facts) {
	without := func(name string, ids []core.CellId, row func(core.CellFacts) (Row, bool)) []core.CellId {
		return slices.DeleteFunc(slices.Clone(ids), func(id core.CellId) bool {
			at, known := slices.BinarySearchFunc(facts.Cells, id, byId)
			if !known {
				return false
			}
			why, old := row(facts.Cells[at])
			if old {
				c.found = append(c.found, Leftover{Room: id, Row: why, Words: "it is in " + name})
			}
			return old
		})
	}
	fenced := func(room core.CellFacts) (Row, bool) {
		_, is := room.Phase.(core.PhaseFenced)
		return AfterFence, is
	}
	facts.Lists.EvictionPermits = without("evictionPermits", facts.Lists.EvictionPermits, fenced)
	facts.Lists.Resuming = without("resuming", facts.Lists.Resuming, fenced)
	facts.Lists.Confirming = without("confirming", facts.Lists.Confirming, func(room core.CellFacts) (Row, bool) {
		if row, is := fenced(room); is {
			return row, true
		}
		return LostConfirm, !readsOwnerToday(room.Phase)
	})

	waits := map[core.OpId]core.CellId{}
	for _, room := range facts.Cells {
		for _, op := range opsToday(room) {
			waits[op] = room.Id
		}
	}
	listed := map[core.OpId]bool{}
	facts.Lists.Ops = slices.DeleteFunc(slices.Clone(facts.Lists.Ops), func(op core.OpFacts) bool {
		listed[op.Op] = true
		if waits[op.Op] == op.Cell {
			return false
		}
		c.found = append(c.found, Leftover{Room: op.Cell, Row: NobodyWaits, Words: fmt.Sprintf("operation %d", op.Op)})
		return true
	})
	for _, room := range facts.Cells {
		firing, ok := room.Firing.Get()
		if !ok || listed[firing.Op] {
			continue
		}
		c.found = append(c.found, Leftover{Room: room.Id, Row: NobodyFindsRoom, Words: fmt.Sprintf("the alarm run %d", firing.Op)})
		facts.Lists.Ops = append(facts.Lists.Ops, core.OpFacts{Op: firing.Op, Cell: room.Id})
	}
	slices.SortFunc(facts.Lists.Ops, func(a, b core.OpFacts) int { return compareOps(a.Op, b.Op) })
}
