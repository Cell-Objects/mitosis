package dial

import (
	"fmt"
	"sync"
	"time"
)

type Limits struct {
	Conns     int
	PerSecond float64
	Burst     int
}

type LimitError struct {
	Tenant string
	What   string
}

func (e *LimitError) Error() string {
	return fmt.Sprintf("outbound %s limit reached", e.What)
}

type limiter struct {
	limits func(tenant string) Limits
	now    func() time.Time

	mu      sync.Mutex
	tenants map[string]*usage
	sweep   time.Time
}

type usage struct {
	conns  int
	tokens float64
	at     time.Time
	full   time.Time
}

const sweepEvery = time.Minute

func (l *limiter) get(tenant string, limits Limits, now time.Time) *usage {
	if now.Sub(l.sweep) >= sweepEvery {
		l.sweep = now
		for name, u := range l.tenants {
			if u.conns == 0 && !u.full.After(now) {
				delete(l.tenants, name)
			}
		}
	}
	u := l.tenants[tenant]
	if u == nil {
		u = &usage{tokens: float64(max(limits.Burst, 1)), at: now}
		l.tenants[tenant] = u
	}
	return u
}

func (l *limiter) start(tenant string) error {
	limits := l.limits(tenant)
	if limits.PerSecond <= 0 {
		return nil
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.now()
	u := l.get(tenant, limits, now)
	burst := float64(max(limits.Burst, 1))
	u.tokens = min(burst, u.tokens+now.Sub(u.at).Seconds()*limits.PerSecond)
	u.at = now
	if u.tokens < 1 {
		return &LimitError{Tenant: tenant, What: "rate"}
	}
	u.tokens--
	u.full = now.Add(time.Duration((burst - u.tokens) / limits.PerSecond * float64(time.Second)))
	return nil
}

func (l *limiter) open(tenant string) error {
	limits := l.limits(tenant)
	l.mu.Lock()
	defer l.mu.Unlock()
	u := l.get(tenant, limits, l.now())
	if limits.Conns > 0 && u.conns >= limits.Conns {
		return &LimitError{Tenant: tenant, What: "connections"}
	}
	u.conns++
	return nil
}

func (l *limiter) close(tenant string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if u := l.tenants[tenant]; u != nil {
		u.conns--
	}
}
