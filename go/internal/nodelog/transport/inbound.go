package transport

import (
	"io"
	"net/http"
	"sync"
	"time"
)

const inboundRoom = 4 * serveReadChunk

type bodyStream struct {
	body    io.Reader
	w       http.ResponseWriter
	control *http.ResponseController
	pumped  chan struct{}

	mu     sync.Mutex
	change *sync.Cond
	buf    []byte
	err    error
	closed bool
	cut    bool
}

func newBodyStream(w http.ResponseWriter, r *http.Request) *bodyStream {
	s := &bodyStream{body: r.Body, w: w, control: http.NewResponseController(w), pumped: make(chan struct{})}
	s.change = sync.NewCond(&s.mu)
	go s.pump()
	return s
}

func (s *bodyStream) pump() {
	defer close(s.pumped)
	chunk := make([]byte, serveReadChunk)
	for {
		n, err := s.body.Read(chunk)
		s.mu.Lock()
		for len(s.buf) >= inboundRoom && !s.closed {
			s.change.Wait()
		}
		s.buf = append(s.buf, chunk[:n]...)
		if err != nil {
			s.err = err
		}
		done := s.err != nil || s.closed
		s.change.Broadcast()
		s.mu.Unlock()
		if done {
			return
		}
	}
}

func (s *bodyStream) read(p []byte, wait bool) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for wait && len(s.buf) == 0 && s.err == nil && !s.closed {
		s.change.Wait()
	}
	switch {
	case s.closed:
		return 0, http.ErrBodyReadAfterClose
	case len(s.buf) == 0:
		return 0, s.err
	}
	n := copy(p, s.buf)
	s.buf = s.buf[:copy(s.buf, s.buf[n:])]
	s.change.Broadcast()
	return n, nil
}

func (s *bodyStream) Read(p []byte) (int, error)    { return s.read(p, true) }
func (s *bodyStream) TryRead(p []byte) (int, error) { return s.read(p, false) }

func (s *bodyStream) Write(p []byte) (int, error) {
	n, err := s.w.Write(p)
	if err == nil {
		err = s.control.Flush()
	}
	return n, err
}

func (s *bodyStream) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	s.change.Broadcast()
	if s.err == nil {
		past := time.Unix(1, 0)
		s.cut = s.control.SetReadDeadline(past) == nil
		_ = s.control.SetWriteDeadline(past)
	}
	return nil
}

func (s *bodyStream) join() {
	s.mu.Lock()
	wait := s.cut || s.err != nil
	s.mu.Unlock()
	if wait {
		<-s.pumped
	}
}
