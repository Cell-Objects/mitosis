package client

import (
	"errors"
	"net"
	"os"
	"strconv"
	"sync"
	"syscall"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/egress/dial"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
)

type line struct {
	*dial.Conn

	reading, writing sync.Mutex

	stall time.Duration

	mu     sync.Mutex
	ended  bool
	broken *Error
	spent  bool
}

func newLine(raw *dial.Conn, stall time.Duration) *line {
	return &line{Conn: raw, stall: stall}
}

func (l *line) failure() *Error {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.broken
}

func (l *line) hasEnded() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.ended
}

func (l *line) record(what string, err error) {
	if err == nil || outcome.Ended(err) || errors.Is(err, syscall.EPIPE) || errors.Is(err, net.ErrClosed) {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.broken == nil {
		l.broken = worded(what, err)
	}
}

const tcpClose = 7

func (l *line) gone() bool {
	state, known := l.state()
	return !known || state == tcpClose
}

func after(half *sync.Mutex) {
	half.Lock()
	defer half.Unlock()
}

func (l *line) Read(p []byte) (int, error) {
	l.reading.Lock()
	n, err := l.Conn.Read(p)
	interrupted := errors.Is(err, os.ErrDeadlineExceeded)
	if !interrupted {
		l.record("read", err)
	}
	l.reading.Unlock()
	if err == nil || interrupted {
		return n, err
	}
	if outcome.Ended(err) {
		if !l.gone() {
			return n, err
		}
		after(&l.writing)
	}
	if broken := l.failure(); broken != nil {
		return n, broken.Err
	}
	return n, err
}

const piece = 64 << 10

func (l *line) Write(p []byte) (n int, err error) {
	for err == nil && n < len(p) {
		var m int
		m, err = l.put(p[n:min(len(p), n+piece)])
		n += m
	}
	return n, err
}

func (l *line) put(p []byte) (int, error) {
	l.writing.Lock()
	if broken := l.failure(); broken != nil {
		l.writing.Unlock()
		return 0, broken.Err
	}
	_ = l.Conn.SetWriteDeadline(time.Now().Add(l.stall))
	n, err := l.Conn.Write(p)
	if errors.Is(err, os.ErrDeadlineExceeded) {
		err = l.ranOut(err)
	}
	l.record("write", err)
	l.writing.Unlock()
	if err == nil {
		return n, nil
	}
	if errors.Is(err, syscall.EPIPE) && l.gone() {
		after(&l.reading)
	}
	if broken := l.failure(); broken != nil {
		return n, broken.Err
	}
	return n, err
}

func (l *line) ranOut(err error) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.spent = true
	seconds := strconv.FormatFloat(l.stall.Seconds(), 'f', -1, 64)
	return &Error{Text: "the peer took no data for " + seconds + "s", Err: err}
}

func (l *line) SetWriteDeadline(time.Time) error { return nil }

func (l *line) SetDeadline(t time.Time) error { return l.SetReadDeadline(t) }

func (l *line) CloseWrite() error {
	err := l.shutdown()
	if errors.Is(err, syscall.ENOTCONN) {
		if _, why := l.put(nil); why != nil {
			return why
		}
	}
	return err
}

func (l *line) shutdown() error {
	l.writing.Lock()
	defer l.writing.Unlock()
	if broken := l.failure(); broken != nil {
		return broken.Err
	}
	if l.hasEnded() {
		return nil
	}
	if err := l.Conn.CloseWrite(); err != nil {
		return err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.ended = true
	return nil
}

func (l *line) settle(linger time.Duration, hurried func() bool) {
	l.mu.Lock()
	ended, spent := l.ended, l.spent
	l.mu.Unlock()
	if spent {
		return
	}
	left, _ := l.unacked()
	began := time.Now()
	l.discard(func() bool {
		unacked, known := l.unacked()
		if hurried() || known && !ended && unacked == 0 {
			return true
		}
		if known && unacked < left {
			left = unacked
			began = time.Now()
		}
		limit := linger
		if known && unacked > 0 {
			limit = l.stall
		}
		return time.Since(began) >= limit
	})
}

func (l *line) drain() {
	_ = l.SetReadDeadline(time.Time{})
	buf := make([]byte, 64<<10)
	for left, _ := l.unread(); left > 0; {
		n, err := l.Read(buf[:min(left, len(buf))])
		if err != nil {
			return
		}
		left -= n
	}
}

func (l *line) discard(enough func() bool) {
	buf := make([]byte, 4<<10)
	for look := time.Millisecond; !enough(); look = min(2*look, 100*time.Millisecond) {
		if err := l.SetReadDeadline(time.Now().Add(look)); err != nil {
			return
		}
		switch _, err := l.Read(buf); {
		case err == nil, errors.Is(err, os.ErrDeadlineExceeded):
		case outcome.Ended(err) && !l.hasEnded():
			if state, known := l.state(); known && state == tcpClose {
				return
			}
			time.Sleep(look)
		default:
			return
		}
	}
}

func (l *line) reset() {
	_ = l.SetLinger(0)
	_ = l.Conn.Close()
}

func (l *line) Close() error {
	if l.failure() != nil {
		_ = l.SetLinger(0)
	}
	return l.Conn.Close()
}
