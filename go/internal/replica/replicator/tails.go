package replicator

import (
	"maps"
	"math"
	"sync"

	"github.com/Cell-Objects/mitosis-go/go/internal/facets/place"
)

type Ledger struct {
	mu      sync.Mutex
	tails   map[string]map[string]map[uint64]*tail
	gone    map[string]bool
	withNew map[string]bool
	covered map[cellKey]uint64
	retired map[string]retiredMark

	ended map[string]ending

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
		tails:   map[string]map[string]map[uint64]*tail{},
		gone:    map[string]bool{},
		withNew: map[string]bool{},
		covered: map[cellKey]uint64{},
		retired: map[string]retiredMark{},
		ended:   map[string]ending{},
	}
}

const mostEnded = 1 << 18

type ending struct {
	epoch   uint64
	inOrder bool
}

func (l *Ledger) endInOrder(key cellKey) { l.end(key, true) }

func (l *Ledger) cutOff(key cellKey) { l.end(key, false) }

func (l *Ledger) end(key cellKey, inOrder bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if _, known := l.ended[key.cell]; !known && len(l.ended) >= mostEnded {
		for cell, at := range l.ended {
			if at.inOrder {
				delete(l.ended, cell)
				break
			}
		}
	}
	l.ended[key.cell] = ending{key.epoch, inOrder}
}

func (l *Ledger) endedInOrder(cell string, epoch uint64) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.ended[cell] == ending{epoch, true}
}

type tail struct {
	acked uint64
	*proofs
}

func (t *tail) inBucket() bool {
	return t.durableTXID.Load() >= max(t.acked, t.shippedTXID.Load())
}

const everySave = math.MaxInt64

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
	r.ledger.mu.Lock()
	defer r.ledger.mu.Unlock()
	if covered := c.percellCoverage(); covered > 0 {
		r.ledger.covered[c.key] = max(r.ledger.covered[c.key], covered)
	}
	if r.ledger.isGone(c.key.cell) {
		raise(&c.durableTXID, everySave)
		return
	}
	if acked <= c.percellCoverage() {
		return
	}
	room := place.Room(c.key.cell)
	places := r.ledger.tails[room]
	if places == nil {
		places = map[string]map[uint64]*tail{}
		r.ledger.tails[room] = places
	}
	epochs := places[c.key.cell]
	if epochs == nil {
		epochs = map[uint64]*tail{}
		places[c.key.cell] = epochs
	}
	if known := epochs[c.key.epoch]; known != nil {
		acked = max(acked, known.acked)
	}
	epochs[c.key.epoch] = &tail{acked, c.proofs}
}

func (l *Ledger) tailsBelow(stream string) map[string]map[uint64]*tail {
	l.mu.Lock()
	defer l.mu.Unlock()
	below := map[string]map[uint64]*tail{}
	for name, epochs := range l.tails[place.Room(stream)] {
		if (name == stream || place.IsBelow(name, stream)) && !l.isGone(name) {
			below[name] = maps.Clone(epochs)
		}
	}
	return below
}

func (l *Ledger) creditFolded(folded map[uint64]*tail) {
	for _, tail := range folded {
		raise(&tail.durableTXID, max(tail.acked, tail.shippedTXID.Load()))
	}
}

func (l *Ledger) HasTail(stream string, epoch uint64) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	_, held := l.tails[place.Room(stream)][stream][epoch]
	return held
}

func (l *Ledger) Unproved(stream string, epoch uint64) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.ended[stream] == ending{epoch, false} && !l.isGone(stream) || l.hasTailBelow(stream)
}

func (l *Ledger) HasTailBelow(room string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.hasTailBelow(room)
}

func (l *Ledger) hasTailBelow(room string) bool {
	for name := range l.tails[place.Room(room)] {
		if (name == room || place.IsBelow(name, room)) && !l.isGone(name) {
			return true
		}
	}
	return false
}

func (l *Ledger) dropTails(cell string, folded map[uint64]*tail) {
	l.mu.Lock()
	defer l.mu.Unlock()
	epochs := l.tails[place.Room(cell)][cell]
	for epoch, tail := range folded {
		if epochs[epoch] == tail {
			delete(epochs, epoch)
		}
	}
	if len(epochs) == 0 {
		l.forgetPlace(cell)
	}
}

func (l *Ledger) forgetPlace(name string) {
	room := place.Room(name)
	delete(l.tails[room], name)
	if len(l.tails[room]) == 0 {
		delete(l.tails, room)
	}
}

func (l *Ledger) forgetDeleted(stream string) {
	for name, epochs := range l.tails[place.Room(stream)] {
		if name != stream && !place.IsBelow(name, stream) {
			continue
		}
		for _, tail := range epochs {
			raise(&tail.durableTXID, everySave)
		}
		l.forgetPlace(name)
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
	for _, places := range r.ledger.tails {
		for _, epochs := range places {
			for _, tail := range epochs {
				if !tail.inBucket() {
					return false
				}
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
