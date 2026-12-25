package stall

import (
	"errors"
	"net"
	"os"
	"sync"
	"time"
)

var ErrNotReading = errors.New("the client stopped reading")

const looks = 4

type Conn struct {
	net.Conn
	limit time.Duration

	mu       sync.Mutex
	deadline time.Time
	expect   int
	moved    time.Time
	watch    *time.Timer
	stalled  bool
}

func New(conn net.Conn, limit time.Duration) net.Conn {
	if limit <= 0 {
		return conn
	}
	return &Conn{Conn: conn, limit: limit, moved: time.Now()}
}

func (c *Conn) SetDeadline(t time.Time) error {
	return errors.Join(c.SetReadDeadline(t), c.SetWriteDeadline(t))
}

func (c *Conn) SetWriteDeadline(t time.Time) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.deadline = t
	return c.Conn.SetWriteDeadline(t)
}

func (c *Conn) arm() (own bool, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	next := time.Now().Add(c.limit / looks)
	if !c.deadline.IsZero() && c.deadline.Before(next) {
		next, own = c.deadline, true
	}
	return own, c.Conn.SetWriteDeadline(next)
}

func (c *Conn) look(written int, blocked bool) (stalled bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := time.Now()
	c.expect += written
	waiting, known := unacknowledged(c.Conn)
	switch {
	case !known:
		if written > 0 || !blocked {
			c.moved = now
		}
		waiting = 0
		if blocked {
			waiting = 1
		}
	case waiting < c.expect || waiting == 0:
		c.moved = now
	}
	if known {
		c.expect = waiting
	}
	if waiting > 0 && now.Sub(c.moved) >= c.limit {
		c.stalled = true
	}
	if known && waiting > 0 && !c.stalled && c.watch == nil {
		c.watch = time.AfterFunc(c.limit/looks, c.watched)
	}
	return c.stalled
}

func (c *Conn) watched() {
	c.mu.Lock()
	c.watch = nil
	c.mu.Unlock()
	if c.look(0, false) {
		_ = c.Conn.Close()
	}
}

func (c *Conn) Write(p []byte) (int, error) {
	if c.look(0, false) {
		return 0, ErrNotReading
	}
	written := 0
	for {
		own, err := c.arm()
		if err != nil {
			return written, err
		}
		n, err := c.Conn.Write(p[written:])
		written += n
		late := err != nil && !own && errors.Is(err, os.ErrDeadlineExceeded)
		if c.look(n, late) {
			return written, ErrNotReading
		}
		if !late {
			return written, err
		}
	}
}

func (c *Conn) Close() error {
	c.mu.Lock()
	if c.watch != nil {
		c.watch.Stop()
	}
	c.watch = time.NewTimer(0)
	c.mu.Unlock()
	return c.Conn.Close()
}

func (c *Conn) CloseWrite() error {
	if half, ok := c.Conn.(interface{ CloseWrite() error }); ok {
		return half.CloseWrite()
	}
	return c.Conn.Close()
}
