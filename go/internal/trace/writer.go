package trace

import (
	"bufio"
	"context"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

const keep = 4

const queueLines = 16 << 10

type rotating struct {
	path  string
	limit int64
	f     *os.File
	size  int64
	lost  int64
}

func newRotating(path string, total int64) *rotating {
	return &rotating{path: path, limit: max(total/keep, 64<<10)}
}

func (r *rotating) open() bool {
	if r.f != nil {
		return true
	}
	if err := os.MkdirAll(filepath.Dir(r.path), 0o700); err != nil {
		return false
	}
	f, err := os.OpenFile(r.path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return false
	}
	r.f, r.size = f, 0
	if info, err := f.Stat(); err == nil {
		r.size = info.Size()
	}
	return true
}

func (r *rotating) rotate() {
	_ = r.f.Close()
	r.f = nil
	_ = os.Remove(r.path + "." + strconv.Itoa(keep-1))
	for i := keep - 2; i >= 1; i-- {
		_ = os.Rename(r.path+"."+strconv.Itoa(i), r.path+"."+strconv.Itoa(i+1))
	}
	_ = os.Rename(r.path, r.path+".1")
}

func (r *rotating) Write(p []byte) (int, error) {
	if r.f != nil && r.size > 0 && r.size+int64(len(p)) > r.limit {
		r.rotate()
	}
	if !r.open() {
		r.lost += int64(len(p))
		return len(p), nil
	}
	n, err := r.f.Write(p)
	r.size += int64(n)
	if err != nil {
		r.lost += int64(len(p) - n)
		_ = r.f.Close()
		r.f = nil
	}
	return len(p), nil
}

func (r *rotating) Close() error {
	if r.f == nil {
		return nil
	}
	err := r.f.Close()
	r.f = nil
	return err
}

type queue struct {
	lines   chan *[]byte
	dropped atomic.Uint64
	done    chan struct{}
	mu      sync.RWMutex
	closed  bool
}

func newQueue(s *sink, out io.WriteCloser) *queue {
	q := &queue{lines: make(chan *[]byte, queueLines), done: make(chan struct{})}
	go q.run(s, out)
	return q
}

func (q *queue) put(bp *[]byte) {
	q.mu.RLock()
	defer q.mu.RUnlock()
	if q.closed {
		q.dropped.Add(1)
		buffers.Put(bp)
		return
	}
	select {
	case q.lines <- bp:
	default:
		q.dropped.Add(1)
		buffers.Put(bp)
	}
}

func (q *queue) run(s *sink, out io.WriteCloser) {
	defer close(q.done)
	w := bufio.NewWriterSize(out, 64<<10)
	write := func(bp *[]byte) {
		_, _ = w.Write(*bp)
		if cap(*bp) <= 64<<10 {
			buffers.Put(bp)
		}
	}
	for bp := range q.lines {
		write(bp)
		for more := true; more; {
			select {
			case bp, ok := <-q.lines:
				if !ok {
					more = false
					break
				}
				write(bp)
			default:
				more = false
			}
		}
		q.reportDrops(s, write)
		_ = w.Flush()
	}
	q.reportDrops(s, write)
	_ = w.Flush()
	_ = out.Close()
}

func (q *queue) reportDrops(s *sink, write func(*[]byte)) {
	dropped := q.dropped.Swap(0)
	var lost int64
	if r, ok := s.file.(*rotating); ok {
		lost, r.lost = r.lost, 0
	}
	if dropped > 0 || lost > 0 {
		write(s.build(context.Background(), Node, "trace.dropped",
			[]slog.Attr{slog.Uint64("dropped", dropped), slog.Int64("lost_bytes", lost)}))
	}
}

func (q *queue) close() {
	q.mu.Lock()
	if !q.closed {
		q.closed = true
		close(q.lines)
	}
	q.mu.Unlock()
	select {
	case <-q.done:
	case <-time.After(5 * time.Second):
	}
}
