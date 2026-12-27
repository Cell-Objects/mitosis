package conn

import (
	"context"
	"errors"
	"time"
)

type gate struct {
	maxN     int
	maxBytes int64
	whole    bool
	overtake time.Duration
	n        int
	bytes    int64
	waiters  []*waiter
}

func (c *core) inLine(ctx context.Context, g *gate, w *waiter, line *Line) error {
	var still <-chan time.Time
	var timer *time.Timer
	if line != nil {
		timer = time.NewTimer(line.Patience)
		defer timer.Stop()
		still = timer.C
	}
	var turn <-chan time.Time
	if g.overtake > 0 {
		overtaken := time.NewTimer(g.overtake)
		defer overtaken.Stop()
		turn = overtaken.C
	}
	for {
		select {
		case <-w.ready:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		case <-c.failed:
			return nil
		case <-turn:
			turn = nil
			c.holds(g, w)
			continue
		case <-still:
		}
		c.mu.Lock()
		byNumber := g.n >= g.maxN
		c.mu.Unlock()
		if !line.Still(byNumber) {
			return ErrLineFull
		}
		timer.Reset(max(line.Patience, time.Second))
	}
}

func (c *core) holds(g *gate, w *waiter) {
	c.mu.Lock()
	head := len(g.waiters) > 0 && g.waiters[0] == w && g.n < g.maxN
	if head {
		c.held++
	}
	c.mu.Unlock()
	if head && c.heldHook != nil {
		c.heldHook(w.cell, w.bytes)
	}
}

func (s Spare) from(all gate) gate {
	return gate{maxN: max(all.maxN-s.Ops, 1), maxBytes: max(all.maxBytes-s.Bytes, 1), whole: true}
}

func (l Limits) appsOf(all gate, spare Spare) gate {
	g := spare.from(all)
	g.overtake = l.Overtake
	return g
}

type waiter struct {
	bytes int64
	ready chan struct{}
	cell  string
	since time.Time
}

func (g *gate) passable(w *waiter, now time.Time) bool {
	return g.overtake > 0 && g.n < g.maxN && now.Sub(w.since) < g.overtake
}

func (g *gate) mayGoAhead(cell string, now time.Time) bool {
	if len(g.waiters) == 0 {
		return true
	}
	if !g.passable(g.waiters[0], now) {
		return false
	}
	for _, w := range g.waiters {
		if cell != "" && w.cell == cell {
			return false
		}
	}
	return true
}

func (g *gate) open(bytes int64) bool {
	if g.whole && g.bytes > 0 && g.bytes+bytes > g.maxBytes {
		return false
	}
	return g.n < g.maxN && g.bytes < g.maxBytes
}

func (g *gate) idle() bool { return g.n == 0 && len(g.waiters) == 0 }

func (g *gate) take(bytes int64) {
	g.n++
	g.bytes += bytes
}

func (g *gate) release(bytes int64) {
	g.n--
	g.giveBack(bytes)
}

func (g *gate) giveBack(bytes int64) {
	g.bytes -= bytes
	g.admit(time.Now())
}

func (g *gate) admit(now time.Time) {
	var held map[string]bool
	kept := g.waiters[:0]
	for i, w := range g.waiters {
		if !held[w.cell] && g.open(w.bytes) {
			g.take(w.bytes)
			close(w.ready)
			continue
		}
		kept = append(kept, w)
		if !g.passable(w, now) {
			kept = append(kept, g.waiters[i+1:]...)
			break
		}
		if w.cell != "" {
			if held == nil {
				held = map[string]bool{}
			}
			held[w.cell] = true
		}
	}
	clear(g.waiters[len(kept):])
	g.waiters = kept
}

type Line struct {
	Patience time.Duration
	Still    func(byNumber bool) (wait bool) `required:"decides whether the request waits on behind a full line"`
}

var ErrLineFull = errors.New("the line of requests is full")

func (c *core) acquire(ctx context.Context, g *gate, bytes int64, cell string, line *Line) error {
	if c.err != nil {
		return c.err
	}
	now := time.Now()
	if g.mayGoAhead(cell, now) && g.open(bytes) {
		g.take(bytes)
		return nil
	}
	w := &waiter{bytes: bytes, ready: make(chan struct{}), cell: cell, since: now}
	g.waiters = append(g.waiters, w)
	c.mu.Unlock()
	err := c.inLine(ctx, g, w, line)
	c.mu.Lock()
	if c.err != nil {
		err = c.err
	}
	if err == nil {
		return nil
	}
	select {
	case <-w.ready:
		g.release(bytes)
	default:
		for i, other := range g.waiters {
			if other == w {
				g.waiters = append(g.waiters[:i:i], g.waiters[i+1:]...)
				break
			}
		}
		g.giveBack(0)
	}
	return err
}
