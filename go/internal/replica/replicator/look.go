package replicator

import (
	"context"
	"sync"
	"time"
)

const ownLookAfter = 3 * time.Second

type look struct {
	done chan struct{}
	ours bool
	err  error
}

type looks struct {
	mu   sync.Mutex
	next map[cellKey]*look
}

func (r *Replicator) looksWhoOwns(ctx context.Context, room string, epoch uint64) (bool, error) {
	key := cellKey{room, epoch}
	r.looks.mu.Lock()
	mine, reading := r.looks.next[key]
	if mine == nil {
		mine = &look{done: make(chan struct{})}
		if !reading && !r.tasks.spawn(func() { r.look(key) }) {
			r.looks.mu.Unlock()
			return r.owns(ctx, room, epoch)
		}
		r.looks.next[key] = mine
	}
	r.looks.mu.Unlock()
	select {
	case <-mine.done:
		return mine.ours, mine.err
	case <-time.After(ownLookAfter):
		return r.owns(ctx, room, epoch)
	case <-ctx.Done():
		return false, context.Cause(ctx)
	}
}

func (r *Replicator) look(key cellKey) {
	for {
		r.looks.mu.Lock()
		now := r.looks.next[key]
		if now == nil {
			delete(r.looks.next, key)
			r.looks.mu.Unlock()
			return
		}
		r.looks.next[key] = nil
		r.looks.mu.Unlock()
		now.ours, now.err = r.owns(r.ctx, key.cell, key.epoch)
		close(now.done)
	}
}
