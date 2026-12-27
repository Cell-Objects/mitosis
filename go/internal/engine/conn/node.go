package conn

import (
	"context"
	"net"
	"reflect"
	"strings"
	"sync"

	"google.golang.org/protobuf/proto"

	"github.com/Cell-Objects/mitosis-go/go/internal/engine/lifecycle"
	"github.com/Cell-Objects/mitosis-go/go/internal/engine/wire"
)

type Config[In any] struct {
	Limits     Limits                                                  `optional:"the protocol's limits"`
	Handle     func(ctx context.Context, m In)                         `required:"receives the events"`
	Serve      func(ctx context.Context, r *Request[In]) (work func()) `required:"answers the requests"`
	Unanswered func(m In, kind wire.ErrorKind)                         `required:"counts the requests that no handler answered"`
	Valid      func(envelope []byte) *Refusal                          `required:"refuses what the schema does not allow"`
	Check      func(m In) *Refusal                                     `required:"refuses what names nobody"`
	Invalid    func(m In, why *Refusal)                                `required:"fails whoever waits for what a refused message would have said"`
	Streams    func(m proto.Message) []uint64                          `required:"finds the streams to give back"`
	Ended      func(Owner)                                             `required:"lets go of what a request held once the engine is done with it"`
	Orphan     func(m In)                                              `required:"receives the replies that nobody waits for"`
	Allowed    func(cell string) bool                                  `required:"says which cells the engine may name"`
	Trace      func(sent bool, payload []byte)                         `optional:"the frames are not traced, which costs nothing"`
	Held       func(cell string, bytes int64)                          `optional:"nobody hears that a large request holds the line; Usage counts it"`
}

func (cfg Config[In]) missing() []string {
	var names []string
	v := reflect.ValueOf(cfg)
	for i := range v.NumField() {
		field := v.Type().Field(i)
		if what := field.Tag.Get("required"); what != "" && v.Field(i).IsZero() {
			names = append(names, field.Name+" ("+what+")")
		}
	}
	return names
}

type conn[Out, In message] struct{ c *core }

func newConn[Out, In message](sock net.Conn, cfg Config[In], out, in *kinds, bit uint64, newIn func() message) conn[Out, In] {
	if cfg.Handle == nil || cfg.Orphan == nil {
		panic("conn: Handle and Orphan are required")
	}
	if cfg.Limits == (Limits{}) {
		cfg.Limits = DefaultLimits()
	}
	var zero Out
	outType := zero.ProtoReflect().Type()
	c := &core{
		lim: cfg.Limits, sock: sock, in: in, out: out, handleBit: bit, newIn: newIn, allowed: cfg.Allowed,
		newOut:  func() message { return outType.New().Interface().(message) },
		handler: func(ctx context.Context, m message) { cfg.Handle(ctx, typed[In](m)) },
		orphan:  func(m message) { cfg.Orphan(typed[In](m)) }, trace: cfg.Trace, streamsOf: cfg.Streams,
		heldHook: cfg.Held,
	}
	if cfg.Serve != nil {
		c.serve = func(in *inboundOp, m message) func() {
			r := &Request[In]{Message: typed[In](m), c: c, in: in, m: m}
			work := cfg.Serve(in.ctx, r)
			return func() { r.run(work, cfg.Unanswered) }
		}
	}
	c.valid = cfg.Valid
	if cfg.Check != nil {
		c.check = func(m message) *Refusal { return cfg.Check(typed[In](m)) }
	}
	if cfg.Invalid != nil {
		c.invalid = func(m message, why *Refusal) { cfg.Invalid(typed[In](m), why) }
	}
	if cfg.Ended != nil {
		c.ended = func(h head) { cfg.Ended(Owner{Cell: h.cell, Epoch: h.epoch, ReqID: h.reqID}) }
	}
	c.start()
	return conn[Out, In]{c}
}

type Node struct {
	conn[*wire.ToEngine, *wire.FromEngine]
}

func NewNode(sock net.Conn, cfg Config[*wire.FromEngine]) *Node {
	if missing := cfg.missing(); len(missing) > 0 {
		panic("conn: a node's connection lacks " + strings.Join(missing, ", "))
	}
	return &Node{newConn[*wire.ToEngine](sock, cfg, toEngine, fromEngine, 0,
		func() message { return new(wire.FromEngine) })}
}

type Engine struct {
	conn[*wire.FromEngine, *wire.ToEngine]
}

func NewEngine(sock net.Conn, cfg Config[*wire.ToEngine]) *Engine {
	return &Engine{newConn[*wire.FromEngine](sock, cfg, fromEngine, toEngine, engineBit,
		func() message { return new(wire.ToEngine) })}
}

func (e *Engine) OpenStream(owner Owner, length int64) (*SendStream, error) {
	return e.c.openStream(owner, length)
}

func (n conn[Out, In]) AskThen(ctx context.Context, m Out, done func(Outcome[In])) (op uint64, err error) {
	return n.c.request(ctx, m, nil, nil, nil, nil, func(r message, err error) { done(conclude[In](r, err)) })
}

type Options[In any] struct {
	Queue   context.Context
	Cut     func() error      `optional:"nothing but the wait for room ends the request before it goes"`
	Line    *Line             `optional:"the request waits for its place for as long as the context lasts"`
	Uploads []*Upload         `optional:"the request names no stream"`
	Sent    func(op uint64)   `optional:"the caller needs no op while the request runs"`
	Opened  *lifecycle.Scope  `optional:"the request opened nothing that must end with it"`
	Answer  *lifecycle.Scope  `optional:"the caller takes every stream of a reply that is in time; a late one's are refused"`
	OnLane  func(Outcome[In]) `optional:"nothing depends on the reply's place among the cell's messages"`
	Late    func(Outcome[In]) `optional:"a reply that nobody waits for goes to Config.Orphan"`
}

func (n conn[Out, In]) Ask(ctx context.Context, m Out) Outcome[In] {
	return n.AskWith(ctx, m, Options[In]{})
}

func (n conn[Out, In]) AskWith(ctx context.Context, m Out, options Options[In]) Outcome[In] {
	var (
		mu   sync.Mutex
		life lifecycle.Requester
	)
	ready := make(chan Outcome[In], 1)
	queue := ctx
	if options.Queue != nil {
		queue = options.Queue
	}
	op, err := n.c.request(queue, m, options.Opened, options.Line, options.Uploads, options.Cut, func(r message, err error) {
		o := conclude[In](r, err)
		if options.Answer != nil && r != nil && err == nil {
			n.c.ownStreams(options.Answer, r, wire.StreamCode_STREAM_CODE_CANCELLED)
		}
		if options.OnLane != nil {
			options.OnLane(o)
		}
		mu.Lock()
		waits := r == nil && life.Lost() || r != nil && life.Reply() == lifecycle.ToCaller
		mu.Unlock()
		switch {
		case waits:
			ready <- o
		case options.Late != nil:
			options.Late(o)
		default:
			n.orphan(r, err)
		}
	})
	if err != nil {
		return Unknown[In]{Cause: err}
	}
	if options.Sent != nil {
		options.Sent(op)
	}
	select {
	case o := <-ready:
		return o
	case <-ctx.Done():
	}
	mu.Lock()
	left := life.Leave()
	mu.Unlock()
	if !left {
		return <-ready
	}
	return Unknown[In]{Cause: &AbandonedError{Op: op, Cause: ctx.Err()}, Sent: true}
}

func (n conn[Out, In]) orphan(reply message, err error) {
	if reply == nil || err != nil {
		return
	}
	n.c.refuseStreams(reply, wire.StreamCode_STREAM_CODE_CANCELLED)
	n.c.orphan(reply)
}

func (n conn[Out, In]) Send(ctx context.Context, m Out) error { return n.c.send(ctx, m) }

func (n conn[Out, In]) Reply(ctx context.Context, req In, m Out, uploads ...*Upload) error {
	return n.c.reply(ctx, req, m, uploads)
}

func (n conn[Out, In]) Claim(handle uint64, owner Owner) (*RecvStream, error) {
	return n.c.claim(handle, owner)
}

func (n conn[Out, In]) Refuse(handle uint64, owner Owner, code wire.StreamCode) error {
	return n.c.refuse(handle, owner, code)
}

func (n conn[Out, In]) ReleaseOwner(owner Owner) { n.c.releaseOwner(owner) }

func (n conn[Out, In]) Streams() []StreamInfo { return n.c.streams() }

func (n conn[Out, In]) EndStreams(code wire.StreamCode, handles ...uint64) {
	n.c.endStreams(code, handles)
}

type Usage struct {
	Messages, StreamData int64
	OpsOut, OpsIn        int
	Streams              int
	Unsent               int64
	Pool                 int64
	LineHeld             uint64
	Waiting              int
}

func (n conn[Out, In]) Usage() Usage {
	c := n.c
	c.mu.Lock()
	defer c.mu.Unlock()
	waiting := len(c.apps.waiters) + len(c.ops.waiters)
	for _, l := range c.lanesOut {
		waiting += len(l.apps.waiters) + len(l.ops.waiters)
	}
	return Usage{
		Waiting:  waiting,
		Messages: c.inWindow, StreamData: c.buffered, OpsOut: len(c.pending), OpsIn: len(c.inOps),
		Streams: len(c.sends) + len(c.recvs), Unsent: c.unsent.bytes, Pool: c.pool, LineHeld: c.held,
	}
}

func (n conn[Out, In]) Close() error { return n.c.close() }

func (n conn[Out, In]) Shutdown(ctx context.Context) error { return n.c.shutdown(ctx) }

func (n conn[Out, In]) Failed() <-chan struct{} { return n.c.failed }

func (n conn[Out, In]) Done() <-chan struct{} { return n.c.done }

func (n conn[Out, In]) Err() error {
	n.c.mu.Lock()
	defer n.c.mu.Unlock()
	return n.c.err
}
