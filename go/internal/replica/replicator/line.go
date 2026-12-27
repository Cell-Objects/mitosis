package replicator

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/Cell-Objects/mitosis-go/go/internal/facets/place"
)

type line struct {
	parent *cell
	ticket uint64
	turn   semaphore
}

func (r *Replicator) findLine(c *cell) error {
	if made := place.Made(c.key.cell); made == 0 || made != c.key.epoch {
		return nil
	}
	parent := r.cells[cellKey{place.Above(c.key.cell)[0], c.key.epoch}]
	if parent == nil {
		return fmt.Errorf("%s: %w", c.key, errNoParent)
	}
	if parent.lineTurn == nil {
		parent.lineTurn = newSemaphore(1)
	}
	c.line.Store(&line{parent, parent.reqSeq.Load() + 1, parent.lineTurn})
	return nil
}

var errNoParent = errors.New("its parent is not open")

func (l *line) inFolder() bool { return l.parent.folderSeq.Load() >= l.ticket }

func (l *line) inBucket() bool { return l.parent.syncedSeq.Load() >= l.ticket }

func (l *line) ahead() bool { return l.parent.submittedSeq.Load() >= l.ticket || l.inBucket() }

func (c *cell) askForLines() {
	if l := c.line.Load(); l != nil {
		l.parent.askForLines()
		raise(&l.parent.reqSeq, l.ticket)
	}
}

func (c *cell) mayGo(gathered []credit, there func(*line) bool) bool {
	l := c.line.Load()
	if l == nil || there(l) {
		return true
	}
	at, found := slices.BinarySearchFunc(gathered, l.parent.key, func(g credit, key cellKey) int { return compareKeys(g.cell.key, key) })
	return found && gathered[at].cell == l.parent && gathered[at].sample.tickets >= l.ticket
}

func (r *Replicator) lineComes(c *cell) bool {
	l := c.line.Load()
	if l == nil || l.inFolder() {
		return false
	}
	if p := l.parent; p.awaitedSeq.Load() < l.ticket {
		raise(&p.uploadedTXID, p.percellCoverage())
		raise(&p.awaitedSeq, l.ticket)
		r.dirty.notify()
	}
	return !l.inFolder()
}

func (c *cell) unsynced() bool { return c.dirty() || c.folderSeq.Load() < c.awaitedSeq.Load() }

func (r *Replicator) lineFirst(ctx context.Context, c *cell) error {
	l := c.line.Load()
	if l == nil {
		return nil
	}
	if !l.inFolder() {
		if err := r.bringLine(ctx, c, l); err != nil {
			return err
		}
	}
	c.line.Store(nil)
	if r.resident(c.key) != c {
		return errClosed
	}
	return nil
}

func (r *Replicator) bringLine(ctx context.Context, c *cell, l *line) error {
	if err := l.turn.acquire(ctx); err != nil {
		return err
	}
	defer l.turn.release()
	return r.bringInTurn(ctx, c, l)
}

func (r *Replicator) lineNow(ctx context.Context, c *cell) (bool, error) {
	l := c.line.Load()
	if l == nil || l.inFolder() {
		return true, nil
	}
	if there, err := r.lineNow(ctx, l.parent); err != nil || !there {
		return false, err
	}
	if !l.turn.tryAcquire() {
		return false, nil
	}
	defer l.turn.release()
	err := r.bringInTurn(ctx, c, l)
	return err == nil, err
}

func (r *Replicator) bringInTurn(ctx context.Context, c *cell, l *line) error {
	if l.inFolder() {
		return nil
	}
	c.askForLines()
	raise(&l.parent.uploadedTXID, l.parent.percellCoverage())
	if err := r.syncCell(ctx, l.parent); err != nil {
		return fmt.Errorf("the parent of %s, which has its line, goes first: %s", c.key, err.Error())
	}
	return nil
}
