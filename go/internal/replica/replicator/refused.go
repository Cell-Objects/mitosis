package replicator

import (
	"errors"

	"github.com/Cell-Objects/mitosis-go/go/internal/facets/place"
)

const (
	mostRefusals = 10
	refusedForMs = 10_000
)

var errUnreadable = errors.New("the engine cannot read the database of a facet, so nothing of its room is proven at this epoch")

func (c *cell) noteAnswer(err error, nowMs uint64) {
	switch {
	case err == nil:
		c.refusals = 0
	case errors.Is(err, ErrRefused) && place.IsFacet(c.key.cell):
		if c.refusals == 0 {
			c.refusedMs = nowMs
		}
		c.refusals++
		c.unreadable = c.refusals >= mostRefusals && nowMs-c.refusedMs >= refusedForMs
	}
}

func (r *Replicator) releaseCaptured(c *cell) {
	giveUp, refusals := c.unreadable, c.refusals
	c.lock.release()
	if !giveUp {
		return
	}
	r.closeGate.Lock()
	defer r.closeGate.Unlock()
	over := r.turn(c.key)
	run := r.endRun(c)
	if run == nil {
		over()
		return
	}
	r.log.Error("the engine cannot read a facet's database; its stream is closed, and the room must be restored",
		"event", "facet_given_up", "cell", c.key.cell, "epoch", c.key.epoch, "refusals", refusals)
	for _, stream := range run {
		stream.ready.notify()
	}
	if !r.closeTasks.spawn(func() { defer over(); r.closeRemoved(c, false) }) {
		over()
		r.keepStopped(c, true)
	}
}

func (r *Replicator) endRun(c *cell) (run []*cell) {
	r.cellsMu.Lock()
	defer r.cellsMu.Unlock()
	if r.cells[c.key] != c {
		return nil
	}
	room := place.Room(c.key.cell)
	for key, stream := range r.cells {
		if key.epoch == c.key.epoch && place.Room(key.cell) == room {
			stream.runOver.Store(true)
			run = append(run, stream)
		}
	}
	r.recordTail(c)
	delete(r.cells, c.key)
	return run
}

func (r *Replicator) GivenUp(room string, epoch uint64) bool {
	c := r.resident(cellKey{room, epoch})
	return c != nil && c.runOver.Load()
}

func (b *Brought) GivenUp() bool { return b.cell != nil && b.cell.runOver.Load() }
