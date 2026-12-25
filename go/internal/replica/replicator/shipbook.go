package replicator

import "sync"

type shipBook struct {
	mu          sync.Mutex
	epoch       uint64
	coveredSeq  uint64
	outstanding []*bookedBatch
}

type bookedBatch struct {
	settled bool
	ok      bool
	lastSeq uint64
	rows    []coveredRows
}

func (b *shipBook) ship(epoch uint64, rows []coveredRows, send func(covered uint64) Round) (Round, *bookedBatch, uint64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	switch {
	case epoch > b.epoch:
		b.epoch, b.coveredSeq, b.outstanding = epoch, 0, nil
	case epoch < b.epoch:
		return send(0), nil, 0
	}
	b.advance()
	covered := b.coveredSeq
	round := send(covered)
	if round == nil {
		return nil, nil, covered
	}
	booked := &bookedBatch{rows: rows}
	b.outstanding = append(b.outstanding, booked)
	return round, booked, covered
}

func (b *shipBook) settle(booked *bookedBatch, lastSeq uint64, ok bool) {
	if booked == nil {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if !booked.settled {
		booked.settled, booked.ok, booked.lastSeq = true, ok, lastSeq
	}
}

func (b *shipBook) advance() {
	for len(b.outstanding) > 0 {
		front := b.outstanding[0]
		if !front.settled {
			break
		}
		if front.ok {
			if !batchInBucket(&front.rows) {
				break
			}
			b.coveredSeq = max(b.coveredSeq, front.lastSeq)
		}
		b.outstanding[0] = nil
		b.outstanding = b.outstanding[1:]
	}
	if len(b.outstanding) == 0 {
		b.outstanding = nil
	}
}
