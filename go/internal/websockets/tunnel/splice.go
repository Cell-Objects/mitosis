package tunnel

import (
	"context"
	"io"
	"net"
	"sync"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/policy/schedule"
)

const spliceLinger = 2 * time.Second

const ownerUnavailable = "\x88\x13\x03\xf4owner unavailable"

func Splice(client, owner net.Conn) { splice(client, owner, spliceLinger) }

func splice(client, owner net.Conn, linger time.Duration) {
	defer func() { _ = owner.Close() }()
	defer func() { _ = client.Close() }()
	var up sync.WaitGroup
	defer up.Wait()
	up.Go(func() {
		if copyClient(owner, client) {
			_ = owner.Close()
			_ = client.SetWriteDeadline(time.Unix(1, 0))
			return
		}
		_, _ = io.Copy(io.Discard, client)
	})
	if appendClose := copyOwner(client, owner); appendClose {
		_, _ = io.WriteString(client, ownerUnavailable)
	}
	if half, ok := client.(interface{ CloseWrite() error }); !ok || half.CloseWrite() != nil {
		_ = client.Close()
	}
	_ = client.SetReadDeadline(time.Now().Add(linger))
}

func copyClient(owner io.Writer, client io.Reader) bool {
	buffer := make([]byte, 8<<10)
	for {
		n, err := client.Read(buffer)
		if n > 0 {
			if _, err := owner.Write(buffer[:n]); err != nil {
				return false
			}
		}
		if err != nil {
			return true
		}
	}
}

func copyOwner(client io.Writer, owner io.Reader) bool {
	var scanner schedule.WebSocketCloseScanner
	buffer := make([]byte, 8<<10)
	for {
		n, err := owner.Read(buffer)
		if n > 0 {
			if _, err := client.Write(buffer[:n]); err != nil {
				return false
			}
			scanner.Observe(buffer[:n])
		}
		if err != nil {
			return scanner.CanAppendClose()
		}
	}
}

type Parking struct {
	mu     sync.Mutex
	next   uint64
	parked map[uint64]parkedUpgrade
	open   map[uint64]int
	closed bool
}

type parkedUpgrade struct {
	conn    net.Conn
	cancel  func()
	request uint64
}

func (p *Parking) Open(request uint64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return
	}
	if p.open == nil {
		p.open = map[uint64]int{}
	}
	p.open[request]++
}

func (p *Parking) Park(request uint64, conn net.Conn, cancel func()) (id uint64) {
	p.mu.Lock()
	_, open := p.open[request]
	if p.closed || !open {
		p.mu.Unlock()
		drop(conn, cancel)
		return 0
	}
	defer p.mu.Unlock()
	if p.parked == nil {
		p.parked = map[uint64]parkedUpgrade{}
	}
	p.next++
	p.parked[p.next] = parkedUpgrade{conn: conn, cancel: cancel, request: request}
	return p.next
}

func (p *Parking) Claim(request, id uint64) (conn net.Conn, cancel func(), ok bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	entry, ok := p.parked[id]
	if !ok || entry.request != request {
		return nil, nil, false
	}
	delete(p.parked, id)
	return entry.conn, entry.cancel, true
}

func (p *Parking) Release(request uint64) {
	p.mu.Lock()
	if keys := p.open[request]; keys > 1 {
		p.open[request] = keys - 1
		p.mu.Unlock()
		return
	}
	delete(p.open, request)
	var left []parkedUpgrade
	for id, entry := range p.parked {
		if entry.request == request {
			left = append(left, entry)
			delete(p.parked, id)
		}
	}
	p.mu.Unlock()
	for _, entry := range left {
		drop(entry.conn, entry.cancel)
	}
}

func (p *Parking) Close() {
	p.mu.Lock()
	p.closed = true
	left := p.parked
	p.parked, p.open = nil, nil
	p.mu.Unlock()
	for _, entry := range left {
		drop(entry.conn, entry.cancel)
	}
}

func (p *Parking) Len() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.parked)
}

func Ending(conn net.Conn, cancel func()) net.Conn {
	if cancel == nil {
		return conn
	}
	return &ending{Conn: conn, cancel: cancel}
}

type ending struct {
	net.Conn
	cancel func()
}

func (e *ending) Close() error {
	err := e.Conn.Close()
	e.cancel()
	return err
}

func drop(conn net.Conn, cancel func()) {
	_ = conn.Close()
	if cancel != nil {
		cancel()
	}
}

type Splices struct {
	Linger time.Duration

	mu     sync.Mutex
	closed bool
	conns  map[net.Conn]net.Conn
	done   sync.WaitGroup
}

func (s *Splices) Run(client, owner net.Conn) {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		_, _ = client.Close(), owner.Close()
		return
	}
	if s.conns == nil {
		s.conns = map[net.Conn]net.Conn{}
	}
	s.conns[client] = owner
	s.done.Add(1)
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		delete(s.conns, client)
		s.mu.Unlock()
		s.done.Done()
	}()
	linger := s.Linger
	if linger <= 0 {
		linger = spliceLinger
	}
	splice(client, owner, linger)
}

func (s *Splices) Wait(ctx context.Context) {
	s.mu.Lock()
	s.closed = true
	for _, owner := range s.conns {
		_ = owner.Close()
	}
	s.mu.Unlock()
	done := make(chan struct{})
	go func() { s.done.Wait(); close(done) }()
	select {
	case <-done:
	case <-ctx.Done():
	}
}

func (s *Splices) Cut() {
	s.mu.Lock()
	s.closed = true
	for client, owner := range s.conns {
		_, _ = client.Close(), owner.Close()
	}
	s.mu.Unlock()
	s.done.Wait()
}
