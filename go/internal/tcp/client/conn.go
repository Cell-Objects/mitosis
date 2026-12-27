package client

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
)

type Conn struct {
	client  *Client
	line    *line
	session *tls.Conn
	strict  bool

	reading, writing chan struct{}

	hurried atomic.Bool

	mu       sync.Mutex
	over     error
	upgraded bool
}

func (c *Client) conn(l *line) *Conn {
	return &Conn{client: c, line: l, reading: make(chan struct{}, 1), writing: make(chan struct{}, 1)}
}

func (c *Conn) stream() net.Conn {
	if c.session != nil {
		return c.session
	}
	return c.line
}

func (c *Conn) isOver() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.over
}

func (c *Conn) retire() bool {
	failure := c.Failure()
	if failure == nil {
		failure = ErrClosed
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.over != nil {
		return false
	}
	c.over = failure
	return true
}

func (c *Conn) Failure() error {
	if broken := c.line.failure(); broken != nil {
		return broken
	}
	return nil
}

func (c *Conn) failed(what string, err error) error {
	if over := c.isOver(); over != nil {
		return over
	}
	if errors.Is(err, net.ErrClosed) {
		return ErrClosed
	}
	c.line.record(what, err)
	if first := c.line.failure(); first != nil {
		err = first.Err
	}
	return worded(what, err)
}

func (c *Conn) Read(p []byte) (int, error) {
	c.reading <- struct{}{}
	defer func() { <-c.reading }()
	if over := c.isOver(); over != nil {
		return 0, over
	}
	n, err := c.stream().Read(p)
	if err == nil {
		return n, nil
	}
	if outcome.Ended(err) {
		if c.strict && c.line.SawEOF() {
			err = &Error{Text: "peer closed connection without sending TLS close_notify", Err: io.ErrUnexpectedEOF}
		} else if c.isOver() == nil {
			return n, io.EOF
		}
	}
	return n, c.failed("read", err)
}

func (c *Conn) Write(p []byte) error {
	c.writing <- struct{}{}
	defer func() { <-c.writing }()
	if over := c.isOver(); over != nil {
		return over
	}
	if c.line.hasEnded() {
		return ErrClosed
	}
	if _, err := c.stream().Write(p); err != nil {
		return c.failed("write", err)
	}
	return nil
}

func (c *Conn) CloseWrite() error {
	c.writing <- struct{}{}
	defer func() { <-c.writing }()
	if over := c.isOver(); over != nil {
		return over
	}
	var err error
	if c.session != nil {
		err = c.session.CloseWrite()
	}
	if err == nil {
		err = c.line.CloseWrite()
	}
	if err != nil {
		return c.failed("write", err)
	}
	return nil
}

func (c *Conn) StartTLS(ctx context.Context, serverName string) (*Conn, error) {
	if c.Secure() {
		return nil, ErrSecure
	}
	ctx, cancel := context.WithTimeoutCause(ctx, c.client.config.Reach, errTimeout)
	defer cancel()
	select {
	case c.writing <- struct{}{}:
	case <-ctx.Done():
		if !c.retire() {
			return nil, c.isOver()
		}
		c.line.reset()
		return nil, worded("TLS handshake", context.Cause(ctx))
	}
	first := c.retire()
	<-c.writing
	if !first {
		return nil, c.isOver()
	}
	c.stopReading()
	next, err := c.client.handshake(ctx, c.line, serverName, false)
	if err != nil {
		return nil, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.upgraded = true
	return next, nil
}

func (c *Conn) stopReading() {
	_ = c.line.SetReadDeadline(time.Unix(1, 0))
	c.reading <- struct{}{}
	<-c.reading
	_ = c.line.SetReadDeadline(time.Time{})
}

func (c *Conn) awaitWriting() {
	c.line.discard(func() bool { return len(c.writing) == 0 })
	c.writing <- struct{}{}
	<-c.writing
}

func (c *Conn) Finish() { c.Cut(true) }

func (c *Conn) Cut(clean bool) {
	if !c.retire() {
		return
	}
	c.stopReading()
	c.awaitWriting()
	clean = clean && c.line.CloseWrite() == nil
	c.line.settle(c.client.config.Linger, c.hurried.Load)
	if !clean {
		c.line.reset()
		return
	}
	c.line.drain()
	_ = c.line.Close()
}

func (c *Conn) Hurry() { c.hurried.Store(true) }

func (c *Conn) Secure() bool { return c.session != nil }

func (c *Conn) HasMore() bool {
	waiting, known := c.line.unread()
	return waiting > 0 || !known || c.Secure()
}

func (c *Conn) Abort() {
	c.retire()
	c.mu.Lock()
	upgraded := c.upgraded
	c.mu.Unlock()
	if !upgraded {
		c.line.reset()
	}
}
