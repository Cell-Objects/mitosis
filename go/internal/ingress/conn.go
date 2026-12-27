package ingress

import (
	"context"
	"errors"
	"net"
	"net/http"
	"os"
	"sync"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/ingress/cellcall"
	"github.com/Cell-Objects/mitosis-go/go/internal/ingress/stall"
	"github.com/Cell-Objects/mitosis-go/go/internal/line"
	policyline "github.com/Cell-Objects/mitosis-go/go/internal/policy/line"
)

type conn struct {
	net.Conn

	mu       sync.Mutex
	deadline time.Time
	kicked   bool
	dead     bool
	readErr  error

	visitors *visitors
	closed   sync.Once
}

func (c *conn) Close() error {
	err := c.Conn.Close()
	if c.visitors != nil {
		c.closed.Do(func() { c.visitors.open.Add(-1) })
	}
	return err
}

func (c *conn) departure() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if line.GoneOf(c.readErr) == policyline.Vanished {
		return cellcall.ErrVanished
	}
	return cellcall.ErrDisconnected
}

type connKey struct{}

func connContext(ctx context.Context, c net.Conn) context.Context {
	return context.WithValue(ctx, connKey{}, c)
}

func connOf(r *http.Request) *conn {
	c, _ := r.Context().Value(connKey{}).(*conn)
	return c
}

func (c *conn) SetReadDeadline(t time.Time) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.deadline, c.kicked = t, false
	return c.Conn.SetReadDeadline(t)
}

func (c *conn) SetDeadline(t time.Time) error {
	return errors.Join(c.SetReadDeadline(t), c.Conn.SetWriteDeadline(t))
}

func (c *conn) interrupt() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.kicked = true
	_ = c.Conn.SetReadDeadline(time.Unix(1, 0))
}

func (c *conn) Read(p []byte) (int, error) {
	for {
		c.mu.Lock()
		dead := c.dead
		c.mu.Unlock()
		if dead {
			return 0, os.ErrDeadlineExceeded
		}
		n, err := c.Conn.Read(p)
		if err == nil || !errors.Is(err, os.ErrDeadlineExceeded) {
			if err != nil {
				c.mu.Lock()
				if c.readErr == nil {
					c.readErr = err
				}
				c.mu.Unlock()
			}
			return n, err
		}
		c.mu.Lock()
		kicked := c.kicked
		if kicked {
			c.kicked = false
			_ = c.Conn.SetReadDeadline(c.deadline)
			c.dead = len(p) != 1
		}
		c.mu.Unlock()
		if !kicked || len(p) != 1 || n > 0 {
			return n, err
		}
	}
}

func (c *conn) Resting() time.Duration {
	if watched, ok := c.Conn.(*stall.Conn); ok {
		return watched.Resting()
	}
	return 0
}

func (c *conn) CloseWrite() error {
	if half, ok := c.Conn.(interface{ CloseWrite() error }); ok {
		return half.CloseWrite()
	}
	return c.Conn.Close()
}
