package host

import (
	"context"
	"errors"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/engine/conn"
	"github.com/Cell-Objects/mitosis-go/go/internal/engine/wire"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
	"github.com/Cell-Objects/mitosis-go/go/internal/tcp/client"
)

const ownerPatience = 2 * time.Second

var (
	errAborted = errors.New("the application aborted the connection")
	errEnded   = errors.New("the connection has ended")
)

type pump struct {
	entry         *entry
	peer          *client.Conn
	write         *conn.RecvStream
	read          *conn.SendStream
	linger, stall time.Duration

	ctx context.Context
	end context.CancelCauseFunc

	halves   atomic.Int32
	wrote    atomic.Bool
	readOnce sync.Once
	readOver chan struct{}
	done     chan struct{}
}

func newPump(e *entry, peer *client.Conn, write *conn.RecvStream, from *client.Client) *pump {
	p := &pump{
		entry: e, peer: peer, write: write, linger: from.Linger(), stall: from.Stall(),
		readOver: make(chan struct{}), done: make(chan struct{}),
	}
	p.ctx, p.end = context.WithCancelCause(e.table.ctx)
	p.halves.Store(2)
	return p
}

type ending uint8

const (
	ended ending = iota
	finished
	broken
	failed
)

func (p *pump) run() {
	defer close(p.done)
	var helpers sync.WaitGroup
	helpers.Go(p.receive)
	helpers.Go(p.watch)
	mine := p.close(p.send())
	helpers.Wait()
	if mine {
		p.entry.gone()
	}
}

func (p *pump) upgrade(ctx context.Context, serverName string) (*client.Conn, error) {
	p.read.Reset(wire.StreamCode_STREAM_CODE_CLOSED, "")
	reason := ""
	if failure := p.peer.Failure(); failure != nil {
		reason = failure.Error()
	}
	p.write.CancelWith(wire.StreamCode_STREAM_CODE_CLOSED, reason)
	next, err := p.peer.StartTLS(ctx, serverName)
	<-p.done
	return next, err
}

func (p *pump) close(how ending) (mine bool) {
	switch how {
	case ended:
		select {
		case <-p.readOver:
		case <-p.ctx.Done():
		}
	case failed:
		enough := p.stall
		if errors.Is(p.peer.Failure(), os.ErrDeadlineExceeded) {
			enough = p.linger
		}
		select {
		case <-p.readOver:
		case <-time.After(enough):
		case <-p.ctx.Done():
		}
	case finished, broken:
	}
	last := p.release()
	p.end(errEnded)
	if last == held {
		return false
	}
	p.peer.Cut(how == ended || how == finished)
	return true
}

func (p *pump) send() ending {
	defer p.write.Cancel(wire.StreamCode_STREAM_CODE_CLOSED)
	for {
		chunk, err := p.write.Next(p.ctx)
		switch {
		case outcome.Ended(err):
			return p.endWriting()
		case err != nil:
			said := p.said()
			if said == wire.StreamCode_STREAM_CODE_FINISHED {
				p.wrote.Store(true)
				return finished
			}
			if said == wire.StreamCode_STREAM_CODE_CANCELLED {
				p.abort(errAborted)
			}
			p.write.CancelWith(wire.StreamCode_STREAM_CODE_CLOSED, p.why(err))
			return broken
		case len(chunk.Data) == 0:
			how := p.endWriting()
			chunk.Release()
			return how
		}
		if err := p.peer.Write(chunk.Data); err != nil {
			p.fail(err)
			chunk.Release()
			return failed
		}
		chunk.Release()
	}
}

func (p *pump) endWriting() ending {
	select {
	case <-p.read.Gone():
		p.readingOver()
	default:
	}
	if err := p.peer.CloseWrite(); err != nil {
		p.fail(err)
		return failed
	}
	p.wrote.Store(true)
	p.halfOver()
	return ended
}

func (p *pump) said() wire.StreamCode {
	if why := p.write.Why(); why != nil && why.Remote {
		return why.Code
	}
	return wire.StreamCode_STREAM_CODE_UNSPECIFIED
}

var large = sync.Pool{New: func() any { return new([64 << 10]byte) }}

func (p *pump) receive() {
	defer p.readingOver()
	small := make([]byte, 4<<10)
	for more := false; ; {
		buf, big := small, (*[64 << 10]byte)(nil)
		if more {
			big = large.Get().(*[64 << 10]byte)
			buf = big[:]
		}
		n, err := p.peer.Read(buf)
		p.hand(buf[:n])
		if big != nil {
			large.Put(big)
		}
		more = n == len(buf) && p.peer.HasMore()
		switch {
		case err == nil:
		case outcome.Ended(err):
			p.readingOver()
			_ = p.read.End()
			return
		default:
			text := p.why(err)
			p.fail(err)
			p.read.ResetAfter(wire.StreamCode_STREAM_CODE_UPSTREAM, text)
			return
		}
	}
}

func (p *pump) hand(b []byte) {
	if _, err := p.read.Write(p.ctx, b); err != nil {
		p.read.Reset(wire.StreamCode_STREAM_CODE_CLOSED, p.why(err))
	}
}

func (p *pump) watch() {
	reset, unread, over := p.write.Broken(), p.read.Gone(), p.entry.ctx.Done()
	var late <-chan time.Time
	for {
		select {
		case <-p.ctx.Done():
			return
		case <-reset:
			reset = nil
			said := p.said()
			if said != wire.StreamCode_STREAM_CODE_FINISHED {
				p.release()
			}
			if said == wire.StreamCode_STREAM_CODE_CANCELLED {
				p.abort(errAborted)
			}
		case <-unread:
			unread = nil
			p.readingOver()
		case <-over:
			over, late = nil, time.After(p.entry.patience())
		case <-late:
			p.release()
			p.end(context.Cause(p.entry.ctx))
		}
	}
}

func (p *pump) readingOver() {
	p.readOnce.Do(func() {
		close(p.readOver)
		p.halfOver()
	})
}

func (p *pump) halfOver() {
	if p.halves.Add(-1) == 0 {
		p.release()
	}
}

func (p *pump) release() place {
	last := p.entry.release(p)
	switch {
	case last != free:
	case p.wrote.Load():
		p.peer.Hurry()
		p.end(errLingerFull)
	default:
		p.abort(errLingerFull)
	}
	return last
}

func (p *pump) fail(err error) {
	text := p.why(err)
	p.release()
	p.write.CancelWith(wire.StreamCode_STREAM_CODE_UPSTREAM, text)
}

func (p *pump) abort(why error) {
	p.end(why)
	if p.entry.isCarriedBy(p) {
		p.peer.Abort()
	}
}

func (p *pump) why(err error) string {
	if failure := p.peer.Failure(); failure != nil {
		return failure.Error()
	}
	if p.ctx.Err() != nil {
		return context.Cause(p.ctx).Error()
	}
	return err.Error()
}
