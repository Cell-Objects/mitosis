package replicator

import (
	"maps"
	"strings"
	"sync"
)

type Ledger struct {
	mu      sync.Mutex
	tails   map[string]map[uint64]*tail
	covered map[cellKey]uint64
	retired map[string]retiredMark

	shipped shipBook

	preservedMu sync.Mutex
	preserved   map[string]*preservedCache
}

func (l *Ledger) preservedOf(watch string) *preservedCache {
	l.preservedMu.Lock()
	defer l.preservedMu.Unlock()
	if l.preserved == nil {
		l.preserved = map[string]*preservedCache{}
	}
	p := l.preserved[watch]
	if p == nil {
		p = &preservedCache{}
		l.preserved[watch] = p
	}
	return p
}

func NewLedger() *Ledger {
	return &Ledger{
		tails:   map[string]map[uint64]*tail{},
		covered: map[cellKey]uint64{},
		retired: map[string]retiredMark{},
	}
}

type tail struct {
	acked uint64
	*proofs
}

func (t *tail) inBucket() bool {
	return t.durableTXID.Load() >= max(t.acked, t.shippedTXID.Load())
}

func (r *Replicator) take(key cellKey) *cell {
	r.cellsMu.Lock()
	defer r.cellsMu.Unlock()
	c := r.cells[key]
	if c != nil {
		r.recordTail(c)
		delete(r.cells, key)
	}
	return c
}

func (r *Replicator) recordTail(c *cell) {
	acked := max(c.shippedTXID.Load(), c.durableTXID.Load())
	if acked <= c.percellCoverage() {
		return
	}
	r.ledger.mu.Lock()
	defer r.ledger.mu.Unlock()
	epochs := r.ledger.tails[c.key.cell]
	if epochs == nil {
		epochs = map[uint64]*tail{}
		r.ledger.tails[c.key.cell] = epochs
	}
	if known := epochs[c.key.epoch]; known != nil {
		acked = max(acked, known.acked)
	}
	epochs[c.key.epoch] = &tail{acked, c.proofs}
}

func (l *Ledger) tailsOf(cell string) map[uint64]*tail {
	l.mu.Lock()
	defer l.mu.Unlock()
	return maps.Clone(l.tails[cell])
}

func (l *Ledger) creditFolded(folded map[uint64]*tail) {
	for _, tail := range folded {
		raise(&tail.durableTXID, max(tail.acked, tail.shippedTXID.Load()))
	}
}

func (l *Ledger) HasTail(stream string, epoch uint64) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	_, held := l.tails[stream][epoch]
	return held
}

func (l *Ledger) dropTails(cell string, folded map[uint64]*tail) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for epoch, tail := range folded {
		if l.tails[cell][epoch] == tail {
			delete(l.tails[cell], epoch)
		}
	}
	if len(l.tails[cell]) == 0 {
		delete(l.tails, cell)
	}
}

func (l *Ledger) forgetDeleted(stream string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for name, epochs := range l.tails {
		if name != stream && !strings.HasPrefix(name, stream+"/") {
			continue
		}
		for _, tail := range epochs {
			raise(&tail.durableTXID, max(tail.acked, tail.shippedTXID.Load()))
		}
		delete(l.tails, name)
	}
}

func (r *Replicator) AllShippedTiered() bool {
	r.cellsMu.Lock()
	defer r.cellsMu.Unlock()
	return r.allShippedTieredLocked()
}

func (r *Replicator) allShippedTieredLocked() bool {
	for _, c := range r.cells {
		if c.durableTXID.Load() < c.shippedTXID.Load() {
			return false
		}
	}
	return true
}

func (r *Replicator) AllFragmentRowsTiered() bool {
	r.cellsMu.Lock()
	defer r.cellsMu.Unlock()
	if !r.allShippedTieredLocked() {
		return false
	}
	r.ledger.mu.Lock()
	defer r.ledger.mu.Unlock()
	for _, epochs := range r.ledger.tails {
		for _, tail := range epochs {
			if !tail.inBucket() {
				return false
			}
		}
	}
	return true
}

func (r *Replicator) AllTailsTiered() bool {
	r.cellsMu.Lock()
	defer r.cellsMu.Unlock()
	if !r.allShippedTieredLocked() {
		return false
	}
	r.ledger.mu.Lock()
	defer r.ledger.mu.Unlock()
	return len(r.ledger.tails) == 0
}

func (r *Replicator) ResidentEpochs() []ResidentEpoch {
	var out []ResidentEpoch
	for _, c := range r.active(everyCell) {
		out = append(out, ResidentEpoch{c.key.cell, c.key.epoch})
	}
	return out
}

type ResidentEpoch struct {
	Cell  string
	Epoch uint64
}
