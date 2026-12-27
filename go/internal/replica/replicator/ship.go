package replicator

import (
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/testhooks"
)

type shipRound struct {
	round   Round
	booked  *bookedBatch
	credits []credit
	covered uint64
	entries int
	bytes   int

	submittedMs uint64
	proof       []testhooks.Rows
	proofCells  []*cell
}

func (s *shipRound) done() <-chan struct{} {
	if s.round == nil {
		return alwaysClosed
	}
	return s.round.Done()
}

func (s *shipRound) release() {
	if s.round != nil {
		s.round.Release()
	}
}

var alwaysClosed = func() chan struct{} {
	c := make(chan struct{})
	close(c)
	return c
}()

type coveredRows struct {
	*proofs
	through uint64
}

func batchInBucket(batch *[]coveredRows) bool {
	for _, rows := range *batch {
		if rows.durableTXID.Load() < rows.through {
			return false
		}
	}
	return true
}

type shipLoop struct {
	r        *Replicator
	ledger   *shipBook
	inflight []*shipRound
	current  Shipper
	epoch    uint64
}

func (r *Replicator) shipLoop() {
	loop := &shipLoop{r: r, ledger: &r.ledger.shipped}
	defer func() {
		for _, round := range loop.inflight {
			loop.ledger.settle(round.booked, 0, false)
			round.release()
		}
	}()
	for loop.step() {
	}
}

func (l *shipLoop) step() bool {
	r := l.r
	if len(l.inflight) == 0 {
		if !r.idle(r.dirtyShip) {
			return false
		}
	} else {
		front := l.inflight[0]
		dirty := false
		full := len(l.inflight) >= max(1, l.current.Pipeline()) || !l.current.Admit()
		if full {
			select {
			case <-r.tasks.stop:
			case <-front.done():
			}
		} else {
			timer := time.NewTimer(r.config.Idle)
			select {
			case <-r.tasks.stop:
			case <-front.done():
			case <-r.dirtyShip:
				dirty = true
			case <-timer.C:
			}
			timer.Stop()
		}
		if r.tasks.isStopped() {
			return false
		}
		if isClosed(front.done()) {
			l.inflight = l.inflight[1:]
			applied := l.apply(front)
			front.release()
			if !applied {
				l.discard(front)
			}
			if dirty {
				r.dirtyShip.notify()
			}
			return true
		}
	}

	if r.config.GroupCommit > 0 && l.queuePending() && !r.pause(r.config.GroupCommit) {
		return false
	}
	sinks := r.registered()
	if sinks == nil || !sinks.shipper.Active() {
		l.discard()
		l.current = nil
		return true
	}
	if epoch := sinks.shipper.Epoch(); l.current == nil || epoch != l.epoch {
		l.discard()
		l.epoch = epoch
	}
	l.current = sinks.shipper
	l.submit()
	return true
}

func (l *shipLoop) queuePending() bool {
	return len(l.r.active(func(c *cell) bool { return isQueue(c.key.cell) && unsubmitted(c) })) > 0
}

func unsubmitted(c *cell) bool {
	tickets := c.reqSeq.Load()
	return tickets > c.submittedSeq.Load() && tickets > c.syncedSeq.Load()
}

func (l *shipLoop) submit() {
	r := l.r
	work := r.active(unsubmitted)
	if len(work) == 0 {
		return
	}

	captures := make([]staged, len(work))
	errs := make([]error, len(work))
	var workers sync.WaitGroup
	width := min(len(work), captureWorkers)
	for worker := range width {
		workers.Go(func() {
			for i := worker; i < len(work); i += width {
				c := work[i]
				captures[i], errs[i] = r.stage(r.ctx, c, &c.submittedTXID, func(txid uint64) bool {
					return txid <= c.durableTXID.Load()
				})
			}
		})
	}
	workers.Wait()

	round := &shipRound{}
	recording := testhooks.Recording()
	var batch []ShipEntry
	for i, c := range work {
		if errs[i] != nil || !c.mayGo(round.credits, (*line).ahead) {
			continue
		}
		for _, row := range captures[i].rows {
			batch = append(batch, ShipEntry{Cell: c.key.cell, Epoch: c.key.epoch, TXID: row.TXID, Bytes: row.Body})
			round.bytes += len(row.Body)
		}
		if recording && len(captures[i].rows) > 0 {
			rows := captures[i].rows
			round.proof = append(round.proof, testhooks.Rows{Cell: c.key.cell, Epoch: c.key.epoch,
				First: rows[0].TXID, Last: rows[len(rows)-1].TXID})
			round.proofCells = append(round.proofCells, c)
		}
		if captures[i].failed == nil {
			round.credits = append(round.credits, credit{c, captures[i].sample, captures[i].position})
		}
	}
	if len(round.credits) == 0 || r.isHalted() {
		return
	}
	round.entries = len(batch)
	round.submittedMs = r.clock.MonoMs()
	if len(batch) > 0 {
		rows := make([]coveredRows, len(round.credits))
		for i, credit := range round.credits {
			rows[i] = coveredRows{credit.cell.proofs, credit.position}
		}
		round.round, round.booked, round.covered = l.ledger.ship(l.epoch, rows, func(covered uint64) Round {
			return l.current.Ship(l.epoch, batch, covered)
		})
	}
	for _, credit := range round.credits {
		proofMark(r.ctx, credit.cell.key, credit.sample.tickets, "submitted", "fleet")
		raise(&credit.cell.submittedTXID, credit.position)
		raise(&credit.cell.submittedSeq, credit.sample.tickets)
	}
	l.inflight = append(l.inflight, round)
}

func (l *shipLoop) apply(round *shipRound) bool {
	if round.round != nil {
		last, ok := round.round.LastSeq()
		l.ledger.settle(round.booked, last, ok && last > round.covered)
		if !ok {
			return false
		}
		traceFleetProof(l.r.ctx, l.epoch, last, round.credits)
		l.r.log.Info("shipped a log batch", "event", "log_ship_round",
			"entries", round.entries, "cells", len(round.credits), "bytes", round.bytes,
			"ship_ms", l.r.clock.MonoMs()-round.submittedMs, "proof_last_seq", last)
		if testhooks.Recording() {
			for i, c := range round.proofCells {
				round.proof[i].Durable = c.durableTXID.Load()
			}
			testhooks.Proof(testhooks.ProofRecord{LogEpoch: l.epoch, FirstSeq: last - uint64(round.entries) + 1,
				LastSeq: last, Rows: round.proof})
		}
	}
	for _, credit := range round.credits {
		if !l.r.creditFleet(credit.cell, credit.sample, credit.position) {
			return false
		}
	}
	if round.round != nil {
		testhooks.PauseCells("ship.credited", round.cells, func() string {
			last, _ := round.round.LastSeq()
			return fmt.Sprintf("log_epoch=%d last_seq=%d", l.epoch, last)
		})
	}
	return true
}

func (s *shipRound) cells() []string {
	cells := make([]string, len(s.credits))
	for at, credit := range s.credits {
		cells[at] = credit.cell.key.cell
	}
	return cells
}

func (l *shipLoop) discard(failed ...*shipRound) {
	if len(l.inflight) == 0 && l.current == nil {
		return
	}
	for _, round := range l.inflight {
		l.ledger.settle(round.booked, 0, false)
		round.release()
	}
	for _, round := range slices.Concat(failed, l.inflight) {
		for _, credit := range round.credits {
			credit.cell.unsubmit()
		}
	}
	l.inflight = nil
	for _, c := range l.r.active(everyCell) {
		c.unsubmit()
	}
}

func (c *cell) unsubmit() {
	c.submittedTXID.Store(c.shippedTXID.Load())
	c.submittedSeq.Store(c.shippedSeq.Load())
}
