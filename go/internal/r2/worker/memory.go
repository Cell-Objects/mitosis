package worker

import (
	"context"
	"sync"
)

type pool struct {
	total, each int64

	mu      sync.Mutex
	used    int64
	workers map[string]int64
	waiting []*claimant
}

type claimant struct {
	worker string
	bytes  int64
	ready  chan struct{}
}

type room struct {
	pool   *pool
	worker string
	bytes  int64
}

func newPool(total, each int64) *pool {
	return &pool{total: total, each: each, workers: map[string]int64{}}
}

func (p *pool) take(worker string, bytes int64) {
	if bytes == 0 {
		return
	}
	p.used += bytes
	p.workers[worker] += bytes
}

func (p *pool) acquire(ctx context.Context, worker string, bytes int64) (*room, error) {
	p.mu.Lock()
	c := &claimant{worker: worker, bytes: bytes, ready: make(chan struct{})}
	p.waiting = append(p.waiting, c)
	p.admit()
	p.mu.Unlock()
	select {
	case <-c.ready:
		return &room{p, worker, bytes}, nil
	case <-ctx.Done():
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	select {
	case <-c.ready:
		p.free(worker, bytes)
	default:
		for i, other := range p.waiting {
			if other == c {
				p.waiting = append(p.waiting[:i:i], p.waiting[i+1:]...)
				break
			}
		}
		p.admit()
	}
	return nil, context.Cause(ctx)
}

func (p *pool) admit() {
	full := map[string]bool{}
	left := p.waiting[:0]
	for i, c := range p.waiting {
		if p.used > 0 && p.used+c.bytes > p.total {
			left = append(left, p.waiting[i:]...)
			break
		}
		if full[c.worker] || p.over(c) {
			full[c.worker] = true
			left = append(left, c)
			continue
		}
		p.take(c.worker, c.bytes)
		close(c.ready)
	}
	clear(p.waiting[len(left):])
	p.waiting = left
}

func (p *pool) over(c *claimant) bool {
	held := p.workers[c.worker]
	return held > 0 && held+c.bytes > p.each
}

func (p *pool) try(worker string, bytes int64) (*room, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.fits(worker, bytes) {
		return nil, false
	}
	p.take(worker, bytes)
	return &room{p, worker, bytes}, true
}

func (p *pool) fits(worker string, bytes int64) bool {
	return len(p.waiting) == 0 && p.used+bytes <= p.total && p.workers[worker]+bytes <= p.each
}

func (p *pool) free(worker string, bytes int64) {
	p.used -= bytes
	if p.workers[worker] -= bytes; p.workers[worker] == 0 {
		delete(p.workers, worker)
	}
	p.admit()
}

func (p *pool) pressed(worker string) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, c := range p.waiting {
		if c.worker == worker || !p.over(c) && p.used+c.bytes > p.total {
			return true
		}
	}
	return false
}

func (r *room) grow(bytes int64) bool {
	r.pool.mu.Lock()
	defer r.pool.mu.Unlock()
	if !r.pool.fits(r.worker, bytes) {
		return false
	}
	r.pool.take(r.worker, bytes)
	r.bytes += bytes
	return true
}

func (r *room) release() {
	if r == nil || r.bytes == 0 {
		return
	}
	r.pool.mu.Lock()
	defer r.pool.mu.Unlock()
	r.pool.free(r.worker, r.bytes)
	r.bytes = 0
}
