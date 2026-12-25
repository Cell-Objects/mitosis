package fetch

import (
	"context"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"sync/atomic"
	"time"
)

type pool struct {
	transport *http.Transport
	used      time.Time
	instead   []*originConn
}

func (c *Client) poolOf(t *tenant, origin string) *pool {
	c.mu.Lock()
	defer c.mu.Unlock()
	p := t.first
	if own := t.own[origin]; own != nil {
		p = own
	}
	p.used = time.Now()
	return p
}

func (c *Client) giveUp(ctx context.Context, t *tenant, origin string, p *pool, silent *originConn) {
	c.mu.Lock()
	defer c.mu.Unlock()
	current := t.own[origin]
	if current == nil {
		current = t.first
	}
	if _, open := c.conns[silent]; !open || current != p {
		return
	}
	instead := []*originConn{silent}
	for _, before := range current.instead {
		if _, open := c.conns[before]; open {
			instead = append(instead, before)
		}
	}
	t.own[origin] = &pool{transport: c.transport(t), used: time.Now(), instead: instead}
	traceGivenUp(ctx, t, origin, c.config.PingAnswer)
}

func (t *tenant) pools() []*pool {
	all := []*pool{t.first}
	for _, p := range t.own {
		all = append(all, p)
	}
	return all
}

func (c *Client) forget(t *tenant, before time.Time) {
	for origin, p := range t.own {
		silent := slices.ContainsFunc(p.instead, func(conn *originConn) bool { _, open := c.conns[conn]; return open })
		if !silent && p.used.Before(before) {
			delete(t.own, origin)
		}
	}
}

func closeIdle(pools []*pool) {
	for _, p := range pools {
		p.transport.CloseIdleConnections()
	}
}

type heard struct {
	bytes atomic.Int64
	asked atomic.Pointer[question]
}

type question struct{ at int64 }

func (h *heard) ask(answer time.Duration, silent func()) {
	q := &question{at: h.bytes.Load()}
	if before := h.asked.Load(); before != nil && before.at == q.at {
		return
	}
	h.asked.Store(q)
	time.AfterFunc(answer, func() {
		if h.bytes.Load() == q.at {
			silent()
		}
		h.asked.CompareAndSwap(q, nil)
	})
}

func (c *originConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	c.heard.bytes.Add(int64(n))
	if c.letGo.Load() {
		return 0, errLetGo
	}
	return n, err
}

func (ex *exchange) unheard() *originConn {
	conn := ex.conn.Load()
	if conn == nil || !ex.wrote.Load() {
		return nil
	}
	raw, h2 := rawConn(*conn)
	if raw == nil || !h2 || raw.heard.bytes.Load() != ex.since.Load() {
		return nil
	}
	return raw
}

func originOf(u *url.URL) string {
	to := target("", u)
	return net.JoinHostPort(to.Host, strconv.Itoa(int(to.Port)))
}
