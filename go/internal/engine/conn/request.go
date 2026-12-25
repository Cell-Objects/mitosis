package conn

import (
	"context"
	"errors"
	"sync"

	"google.golang.org/protobuf/proto"

	"github.com/Cell-Objects/mitosis-go/go/internal/engine/lifecycle"
	"github.com/Cell-Objects/mitosis-go/go/internal/engine/registry"
	"github.com/Cell-Objects/mitosis-go/go/internal/engine/wire"
)

var ErrAnswered = errors.New("the request is already answered")

var errNoOutcome = errors.New("no outcome")

type Refusal struct {
	Kind   wire.ErrorKind
	Text   string
	Reason registry.Reason
}

func Invalid(p *registry.Problem) *Refusal {
	if p == nil {
		return nil
	}
	return &Refusal{Kind: wire.ErrorKind_ERROR_KIND_INVALID_ARGUMENT, Text: p.Error(), Reason: p.Reason}
}

func (r *Refusal) Error() string { return r.Text }

type Request[In any] struct {
	Message In

	c  *core
	in *inboundOp
	m  message

	mu   sync.Mutex
	life lifecycle.Responder

	scope lifecycle.Scope
}

func (r *Request[In]) Own(what string, release func(cause error)) *lifecycle.Owned {
	return r.scope.Own(what, release)
}

func (r *Request[In]) Reply(m proto.Message) error {
	out, ok := m.(message)
	if !ok || out.ProtoReflect().Type() != r.c.newOut().ProtoReflect().Type() {
		return errors.New("the reply is not an envelope this side sends")
	}
	r.mu.Lock()
	first := r.life.Answer()
	r.mu.Unlock()
	if !first {
		r.c.giveBack(out, "nobody took the answer")
		return ErrAnswered
	}
	return r.answer(out)
}

func (r *Request[In]) Refuse(kind wire.ErrorKind, text string) error {
	return r.Reply(r.c.refusal(r.m, kind, text))
}

func (r *Request[In]) answer(m message) error {
	err := r.c.reply(context.Background(), r.m, m)
	if err != nil {
		r.c.giveBack(m, "nobody took the answer")
		if r.c.failure() == nil && !errors.Is(err, ErrNoRequest) {
			_ = r.c.reply(context.Background(), r.m,
				r.c.refusal(r.m, wire.ErrorKind_ERROR_KIND_INTERNAL, "the reply could not be sent: "+err.Error()))
		}
	}
	return err
}

func (r *Request[In]) run(work func(), unanswered func(In, wire.ErrorKind)) {
	r.c.ownStreams(&r.scope, r.m, wire.StreamCode_STREAM_CODE_REFUSED)
	defer func() { r.scope.End(r.withdrawn()) }()
	if work != nil {
		work()
	}
	r.mu.Lock()
	if r.withdrawn() != nil {
		r.life.End(lifecycle.Cancelled)
	}
	why, owed := r.life.Returned()
	r.mu.Unlock()
	if !owed || r.c.failure() != nil {
		return
	}
	kind, text := wire.ErrorKind_ERROR_KIND_INTERNAL, "the request was not answered"
	if why == lifecycle.Cancelled {
		kind, text = wire.ErrorKind_ERROR_KIND_CANCELLED, "the request was withdrawn"
	}
	if unanswered != nil {
		unanswered(r.Message, kind)
	}
	_ = r.answer(r.c.refusal(r.m, kind, text))
}

func (r *Request[In]) withdrawn() error {
	var aborted *AbortedError
	if errors.As(context.Cause(r.in.ctx), &aborted) {
		return aborted
	}
	return nil
}

func (c *core) ownStreams(scope *lifecycle.Scope, m message, code wire.StreamCode) {
	if c.streamsOf == nil {
		return
	}
	owner := Owner{Cell: m.GetCell(), Epoch: m.GetEpoch(), ReqID: m.GetReqId()}
	for _, handle := range c.streamsOf(m) {
		scope.Own("a stream that the peer named", func(cause error) {
			var ended *StreamError
			if errors.As(cause, &ended) {
				_ = c.refuse(handle, owner, ended.Code)
				return
			}
			_ = c.refuse(handle, owner, code)
		})
	}
}

func (c *core) refuseStreams(m message, code wire.StreamCode) {
	if c.streamsOf == nil {
		return
	}
	owner := Owner{Cell: m.GetCell(), Epoch: m.GetEpoch(), ReqID: m.GetReqId()}
	for _, handle := range c.streamsOf(m) {
		_ = c.refuse(handle, owner, code)
	}
}

func (c *core) giveBack(m message, text string) {
	if c.streamsOf != nil {
		c.resetStreams(c.streamsOf(m), text)
	}
}

func (c *core) resetStreams(handles []uint64, text string) {
	if len(handles) == 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, handle := range handles {
		if s := c.sends[handle]; s != nil && s.bound {
			err := &StreamError{Code: wire.StreamCode_STREAM_CODE_CANCELLED, Message: text, BeforeBody: s.sent == 0}
			s.resetLocked(err.Code, err.Message, err)
			s.left()
		}
	}
}

func (c *core) failure() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.err
}
