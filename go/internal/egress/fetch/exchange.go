package fetch

import (
	"context"
	"errors"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/egress/stream"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
)

type exchange struct {
	ctx      context.Context
	cancel   context.CancelCauseFunc
	reach    time.Duration
	conn     atomic.Pointer[net.Conn]
	since    atomic.Int64
	wrote    atomic.Bool
	begun    atomic.Bool
	restSaid bool
	rest     time.Duration

	mu        sync.Mutex
	stopwatch *time.Timer
	sentOn    *originConn
	mark      int64
	use       int
	err       error
	ended     bool
	upload    *stream.Uploader
	onEnd     func()
}

func newExchange(parent context.Context, reach time.Duration, onEnd func()) *exchange {
	ctx, cancel := context.WithCancelCause(parent)
	ex := &exchange{ctx: ctx, cancel: cancel, reach: reach, onEnd: onEnd}
	context.AfterFunc(ctx, func() { ex.fail(context.Cause(ctx)) })
	return ex
}

func (ex *exchange) reaching() {
	ex.mu.Lock()
	defer ex.mu.Unlock()
	if ex.ended || ex.stopwatch != nil {
		return
	}
	ex.stopwatch = time.AfterFunc(ex.reach, func() { ex.fail(ErrTimeout) })
}

func (ex *exchange) reached() {
	ex.mu.Lock()
	defer ex.mu.Unlock()
	if ex.stopwatch != nil {
		ex.stopwatch.Stop()
		ex.stopwatch = nil
	}
}

func (ex *exchange) gotConn(conn net.Conn) {
	raw, h2 := rawConn(conn)
	if raw == nil {
		return
	}
	if h2 {
		raw.began.Store(0)
		ex.wrote.Store(false)
		ex.since.Store(raw.heard.bytes.Load())
		return
	}
	use, gone := raw.given()
	ex.mu.Lock()
	previous, mark := ex.sentOn, ex.mark
	if gone {
		ex.sentOn = nil
	} else {
		ex.sentOn, ex.mark, ex.use = raw, raw.written.Load(), use
		raw.began.Store(ex.mark)
	}
	ex.mu.Unlock()
	switch {
	case previous != nil && previous.written.Load() > mark:
		raw.refuse.Store(true)
		ex.fail(errSentAlready)
	case gone:
		raw.refuse.Store(true)
	}
}

func (ex *exchange) rests() {
	ex.mu.Lock()
	raw, use := ex.sentOn, ex.use
	ex.mu.Unlock()
	if raw != nil && ex.restSaid {
		raw.rests(use, ex.rest, *ex.conn.Load())
	}
}

var errBegun = errors.New("the streamed body was read from already")

func (ex *exchange) again() (io.ReadCloser, error) {
	if ex.begun.Load() {
		return nil, errBegun
	}
	ex.mu.Lock()
	defer ex.mu.Unlock()
	return &upload{ex: ex, source: ex.upload}, nil
}

func (ex *exchange) finish() { ex.end(nil) }

func (ex *exchange) fail(err error) { ex.end(err) }

func (ex *exchange) end(err error) {
	ex.mu.Lock()
	if ex.ended {
		ex.mu.Unlock()
		return
	}
	ex.ended, ex.err = true, err
	upload := ex.upload
	if ex.stopwatch != nil {
		ex.stopwatch.Stop()
	}
	ex.mu.Unlock()
	if err == nil {
		err = stream.ErrFinished
	}
	ex.cancel(err)
	if upload != nil {
		upload.Cancel(err)
	}
	ex.onEnd()
}

func (ex *exchange) cause(err error) error {
	ex.mu.Lock()
	defer ex.mu.Unlock()
	if ex.err != nil {
		return ex.err
	}
	return err
}

type upload struct {
	ex     *exchange
	source *stream.Uploader

	mu     sync.Mutex
	rest   []byte
	ended  bool
	closed atomic.Bool
}

func (b *upload) Read(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if err := b.ex.unsendable(); err != nil {
		return 0, err
	}
	if b.source != nil {
		b.ex.begun.Store(true)
	}
	if len(b.rest) == 0 && !b.ended && b.source != nil {
		data, err := b.source.Next(b.ex.ctx)
		if outcome.Ended(err) {
			b.ended = true
		} else if err != nil {
			if !b.closed.Load() {
				b.ex.fail(err)
			}
			return 0, err
		}
		b.rest = data
	}
	if len(b.rest) == 0 {
		return 0, io.EOF
	}
	n := copy(p, b.rest)
	b.rest = b.rest[n:]
	return n, nil
}

func (ex *exchange) unsendable() error {
	conn := ex.conn.Load()
	if conn == nil {
		return nil
	}
	raw, _ := rawConn(*conn)
	if raw == nil || !raw.broken.Load() {
		return nil
	}
	select {
	case <-ex.ctx.Done():
		return context.Cause(ex.ctx)
	case <-raw.closed:
		return raw.why
	}
}

func (b *upload) Close() error {
	b.closed.Store(true)
	if b.source != nil && b.ex.begun.Load() {
		b.source.Cancel(stream.ErrFinished)
	}
	return nil
}
