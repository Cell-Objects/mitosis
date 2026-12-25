package peertunnel

import (
	"context"
	"net/http"
	"sync"
	"time"
)

type conns struct {
	transport *http.Transport
	expiry    time.Duration

	mu     sync.Mutex
	closed bool
	peers  map[string]*peerConns
}

type peerConns struct {
	open    []*peerConn
	dialing chan struct{}
}

type peerConn struct {
	*http.ClientConn
	idle *time.Timer
}

func (c *conns) acquire(ctx context.Context, addr string, avoid *http.ClientConn) (*http.ClientConn, error) {
	for {
		c.mu.Lock()
		if c.closed {
			c.mu.Unlock()
			return nil, errClosed
		}
		peer := c.peers[addr]
		if peer == nil {
			peer = &peerConns{}
			c.peers[addr] = peer
		}
		live := peer.open[:0]
		var found *http.ClientConn
		for _, conn := range peer.open {
			if conn.Err() != nil {
				conn.idle.Stop()
				_ = conn.Close()
				continue
			}
			live = append(live, conn)
			if found == nil && conn.ClientConn != avoid && conn.InFlight() < maxStreams && conn.Reserve() == nil {
				found = conn.ClientConn
				conn.idle.Stop()
			}
		}
		clear(peer.open[len(live):])
		peer.open = live
		if found != nil {
			c.mu.Unlock()
			return found, nil
		}
		if wait := peer.dialing; wait != nil {
			c.mu.Unlock()
			select {
			case <-wait:
				continue
			case <-ctx.Done():
				return nil, context.Cause(ctx)
			}
		}
		done := make(chan struct{})
		peer.dialing = done
		c.mu.Unlock()

		conn, err := c.dial(ctx, addr)
		c.mu.Lock()
		peer.dialing = nil
		close(done)
		if err == nil && c.closed {
			_ = conn.Close()
			err = errClosed
		}
		if err == nil {
			err = conn.Reserve()
			peer.open = append(peer.open, conn)
		}
		c.mu.Unlock()
		if err != nil {
			return nil, err
		}
		return conn.ClientConn, nil
	}
}

func (c *conns) dial(ctx context.Context, addr string) (*peerConn, error) {
	opened, err := c.transport.NewClientConn(ctx, "http", addr)
	if err != nil {
		return nil, err
	}
	conn := &peerConn{ClientConn: opened}
	conn.idle = time.AfterFunc(c.expiry, func() { c.expire(addr, conn) })
	opened.SetStateHook(func(cc *http.ClientConn) {
		if cc.InFlight() == 0 {
			conn.idle.Reset(c.expiry)
		}
	})
	return conn, nil
}

func (c *conns) expire(addr string, conn *peerConn) {
	c.mu.Lock()
	defer c.mu.Unlock()
	peer := c.peers[addr]
	if peer == nil || conn.InFlight() != 0 && conn.Err() == nil {
		return
	}
	for i, open := range peer.open {
		if open == conn {
			peer.open = append(peer.open[:i:i], peer.open[i+1:]...)
			_ = conn.Close()
		}
	}
	if len(peer.open) == 0 && peer.dialing == nil {
		delete(c.peers, addr)
	}
}

func (c *conns) count() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	total := 0
	for _, peer := range c.peers {
		total += len(peer.open)
	}
	return total
}

func (c *conns) close() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.closed = true
	for _, peer := range c.peers {
		for _, conn := range peer.open {
			conn.idle.Stop()
			_ = conn.Close()
		}
	}
	c.peers = nil
}

func (c *conns) RoundTrip(request *http.Request) (*http.Response, error) {
	response, _, err := c.roundTrip(request, nil)
	return response, err
}

func (c *conns) roundTrip(request *http.Request, avoid *http.ClientConn) (response *http.Response, conn *http.ClientConn, err error) {
	if conn, err = c.acquire(request.Context(), request.URL.Host, avoid); err != nil {
		return nil, nil, err
	}
	response, err = tracedRoundTrip(request, conn)
	return response, conn, err
}
