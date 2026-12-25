package gate

import (
	"context"
	"errors"
	"sync"
)

type Proof interface {
	Wait(ctx context.Context) error
}

var Proven Proof = proven{}

type proven struct{}

func (proven) Wait(context.Context) error { return nil }

type Reason int

const (
	NoGate Reason = iota
	Unproven
	Rejected
	Dropped
	Unpersisted
)

type Refusal struct {
	Reason Reason
	Detail string
}

func (r *Refusal) Error() string {
	switch r.Reason {
	case Unproven:
		return "refusing to send: the write this request follows is not durable (" + r.Detail + ")"
	case Rejected:
		return "refusing to send: the output gate refused the ticket (" + r.Detail + ")"
	case Unpersisted:
		return "refusing to send: the facet's write did not reach its database (" + r.Detail + ")"
	case Dropped:
		return "output gate dropped"
	case NoGate:
		fallthrough
	default:
		return "no output-gate channel"
	}
}

func AsRefusal(err error) *Refusal {
	var r *Refusal
	if errors.As(err, &r) {
		return r
	}
	return &Refusal{Reason: Rejected, Detail: err.Error()}
}

func Check(ctx context.Context, proof Proof) error {
	if proof == nil {
		return nil
	}
	if err := proof.Wait(ctx); err != nil {
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		return AsRefusal(err)
	}
	return nil
}

type Sequencer struct {
	mu   sync.Mutex
	last map[string]*Pass
}

type Pass struct {
	proof Proof
	seq   *Sequencer
	cell  string

	once    sync.Once
	settled chan struct{}
	ahead   *Pass
}

var Ungated = &Pass{}

func (s *Sequencer) Enter(cell string, proof Proof) *Pass {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.last == nil {
		s.last = make(map[string]*Pass)
	}
	p := &Pass{proof: proof, seq: s, cell: cell, settled: make(chan struct{}), ahead: s.last[cell]}
	s.last[cell] = p
	return p
}

func (s *Sequencer) Cells() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.last)
}

func (p *Pass) Gated() bool { return p != Ungated }

func (p *Pass) Wait(ctx context.Context) error {
	if p == Ungated {
		return nil
	}
	if p == nil || p.proof == nil {
		p.Drop()
		return &Refusal{Reason: NoGate}
	}
	for ahead := p.ahead; ahead != nil; ahead = ahead.ahead {
		select {
		case <-ahead.settled:
		case <-ctx.Done():
			p.settle(true)
			return context.Cause(ctx)
		}
	}
	err := Check(ctx, p.proof)
	p.settle(false)
	return err
}

func (p *Pass) Drop() {
	if p != nil && p != Ungated {
		p.settle(true)
	}
}

func (p *Pass) settle(early bool) {
	p.once.Do(func() {
		if !early {
			p.ahead = nil
		}
		close(p.settled)
		p.seq.mu.Lock()
		defer p.seq.mu.Unlock()
		for q := p.seq.last[p.cell]; q != nil; q = q.ahead {
			select {
			case <-q.settled:
			default:
				return
			}
		}
		delete(p.seq.last, p.cell)
	})
}
