package cellhost

import (
	"context"
	"errors"
	"fmt"

	"github.com/Cell-Objects/mitosis-go/go/internal/actor"
	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
	"github.com/Cell-Objects/mitosis-go/go/internal/engine/conn"
	"github.com/Cell-Objects/mitosis-go/go/internal/engine/wire"
	"github.com/Cell-Objects/mitosis-go/go/internal/services/wake"
)

var (
	ErrNotResident = errors.New("the cell is not running in an engine of this node")
	ErrStaleEpoch  = errors.New("the cell runs at another epoch")
	ErrEngineLost  = errors.New("the engine that ran the cell is gone")
)

type LostError struct{ Cause error }

func (e *LostError) Error() string {
	return "the engine that ran this work is gone (" + e.Cause.Error() + ")"
}
func (e *LostError) Unwrap() error        { return e.Cause }
func (e *LostError) Is(target error) bool { return target == ErrEngineLost }

type UnsampledError struct{ Kind wire.ErrorKind }

func (e *UnsampledError) Error() string {
	return "the engine's answer carried no positions and is withheld (" + e.Kind.String() + ")"
}

func KindOf(err error) (wire.ErrorKind, bool) {
	var peer *conn.PeerError
	if errors.As(err, &peer) {
		return peer.Kind, true
	}
	var unsampled *UnsampledError
	if errors.As(err, &unsampled) {
		return unsampled.Kind, true
	}
	return 0, false
}

type phase uint8

const (
	phaseOpening phase = iota
	phaseOpen
	phasePublished
	phaseReleasing
)

type cell struct {
	app       string
	name      string
	epoch     uint64
	node      *conn.Node
	phase     phase
	placement actor.Placement
	alarm     wake.AlarmSnapshot
	base      uint64
	arms      []int64
	requests  map[uint64]*request
	alarms    map[core.OpId]*request
	tickets   replay
	release   *release
	gone      chan struct{}
}

type request struct {
	app        string
	generation uint64
	id         uint64
	cell       *cell
	node       *conn.Node
	op         uint64
	unsent     bool
	abort      option.Opt[actor.CancelReason]
	leaving    bool
	ends       []func(leaving bool)
	holds      []func(context.Context) error
}

type release struct {
	stop     bool
	before   phase
	waiting  int
	done     chan struct{}
	position option.Opt[uint64]
	err      error
}

type final struct {
	epoch    uint64
	position option.Opt[uint64]
}

const maxFinals = 1024

func (h *Host) lookup(name string, epoch uint64) (*cell, error) {
	c := h.cells[name]
	switch {
	case c == nil:
		return nil, fmt.Errorf("%w: %s", ErrNotResident, name)
	case c.epoch != epoch:
		return nil, fmt.Errorf("%w: %s is at %d, not %d", ErrStaleEpoch, name, c.epoch, epoch)
	}
	return c, nil
}

func (h *Host) remove(c *cell) {
	if h.cells[c.name] != c {
		return
	}
	delete(h.cells, c.name)
	for _, r := range c.requests {
		h.dropLocked(r)
	}
	close(c.gone)
}

func (h *Host) dropLocked(r *request) {
	if h.requests[r.id] != r {
		return
	}
	delete(h.requests, r.id)
	h.releaseGivenLocked(r.id)
	if ends := r.ends; len(ends) > 0 {
		r.ends = nil
		leaving := r.leaving
		go func() {
			for _, ended := range ends {
				ended(leaving)
			}
		}()
	}
	if r.cell != nil {
		delete(r.cell.requests, r.id)
		for op, run := range r.cell.alarms {
			if run == r {
				delete(r.cell.alarms, op)
			}
		}
	}
}

func (h *Host) drop(r *request) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.dropLocked(r)
}

func (h *Host) present(c *cell) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.cells[c.name] == c
}

const replayWindow = 4096

type replay struct {
	top  uint64
	seen [replayWindow / 64]uint64
}

func (r *replay) admit(id uint64) bool {
	switch {
	case id == 0:
		return false
	case id > r.top:
		r.shift(id - r.top)
		r.top = id
		r.seen[0] |= 1
		return true
	}
	behind := r.top - id
	if behind >= replayWindow {
		return false
	}
	word, bit := behind/64, uint64(1)<<(behind%64)
	if r.seen[word]&bit != 0 {
		return false
	}
	r.seen[word] |= bit
	return true
}

func (r *replay) shift(n uint64) {
	if n >= replayWindow {
		r.seen = [replayWindow / 64]uint64{}
		return
	}
	words, bits := int(n/64), n%64
	for i := len(r.seen) - 1; i >= 0; i-- {
		var v uint64
		if from := i - words; from >= 0 {
			v = r.seen[from] << bits
			if bits > 0 && from > 0 {
				v |= r.seen[from-1] >> (64 - bits)
			}
		}
		r.seen[i] = v
	}
}

type givenSockets struct {
	keys    int
	sockets map[uint64]string
}

func (h *Host) releaseGivenLocked(id uint64) {
	if g := h.given[id]; g != nil {
		if g.keys--; g.keys <= 0 {
			delete(h.given, id)
		}
	}
}

func (h *Host) givenLocked(id, ws uint64, cell string) bool {
	g := h.given[id]
	return g != nil && cell != "" && g.sockets[ws] == cell
}

func (h *Host) HoldGiven(id uint64) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if g := h.given[id]; g != nil {
		g.keys++
	}
}

func (h *Host) ReleaseGiven(id uint64) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.releaseGivenLocked(id)
}

func (h *Host) MayAnswerWith(id, ws uint64, cell, app string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	c := h.cells[cell]
	return h.givenLocked(id, ws, cell) && c != nil && (c.app == "" || c.app == app)
}
