package logline

import (
	"bytes"
	"io"
	"sync"
	"sync/atomic"
	"time"
)

const QueuedLines = 8192

const flushWait = time.Second

type Lossy struct {
	out     io.Writer
	lines   chan []byte
	stop    chan struct{}
	done    chan struct{}
	closing sync.Once
	closed  atomic.Bool
	dropped atomic.Uint64
}

func NewLossy(out io.Writer, lines int) *Lossy {
	l := &Lossy{out: out, lines: make(chan []byte, lines), stop: make(chan struct{}), done: make(chan struct{})}
	go l.run()
	return l
}

func (l *Lossy) Write(p []byte) (int, error) {
	if l.closed.Load() {
		l.dropped.Add(1)
		return len(p), nil
	}
	select {
	case l.lines <- bytes.Clone(p):
	default:
		l.dropped.Add(1)
	}
	return len(p), nil
}

func (l *Lossy) Dropped() uint64 { return l.dropped.Load() }

func (l *Lossy) Close() error {
	l.closing.Do(func() {
		l.closed.Store(true)
		close(l.stop)
	})
	select {
	case <-l.done:
	case <-time.After(flushWait):
	}
	return nil
}

func (l *Lossy) run() {
	defer close(l.done)
	for {
		select {
		case line := <-l.lines:
			_, _ = l.out.Write(line)
		case <-l.stop:
			for {
				select {
				case line := <-l.lines:
					_, _ = l.out.Write(line)
				default:
					return
				}
			}
		}
	}
}
