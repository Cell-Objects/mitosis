package cellhost

import (
	"context"
	"sync"
	"sync/atomic"
	"time"
)

type Chain struct {
	Depth   int
	Beneath *PerMinute
	Running *atomic.Int32
	Visitor string
}

type chainKey struct{}

func WithChain(ctx context.Context, chain Chain) context.Context {
	return context.WithValue(ctx, chainKey{}, chain)
}

func ChainOf(ctx context.Context) Chain {
	if chain, ok := ctx.Value(chainKey{}).(Chain); ok {
		return chain
	}
	return Chain{Running: new(atomic.Int32)}
}

func WithVisitor(ctx context.Context, host string) context.Context {
	chain := ChainOf(ctx)
	chain.Visitor = host
	return WithChain(ctx, chain)
}

type PerMinute struct {
	mu    sync.Mutex
	began time.Time
	n     int
}

func (p *PerMinute) Add() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	if time.Since(p.began) >= time.Minute {
		p.began = time.Now()
		p.n = 0
	}
	p.n++
	return p.n
}
