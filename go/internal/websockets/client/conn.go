package client

import (
	"context"
	"errors"
	"net/http"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/coder/websocket"

	"github.com/Cell-Objects/mitosis-go/go/internal/egress/gate"
)

type Kind byte

const (
	Text        = Kind(websocket.MessageText)
	Binary      = Kind(websocket.MessageBinary)
	Close  Kind = 8
)

type Message struct {
	Kind   Kind
	Data   []byte
	Code   uint16
	Reason string
}

type Handler interface {
	Message(ctx context.Context, m Message) error
	Closed(code uint16, reason string, clean bool)
}

var ErrBacklog = errors.New("the WebSocket's peer does not read: too much waits to be sent")

var ErrEnded = errors.New("the WebSocket is closed")

const (
	frameOverhead = 64
	unprovenWrite = "cellobjects could not prove the write behind this message durable"
)

type Conn struct {
	Protocol string
	Header   http.Header

	config  Config
	ws      *websocket.Conn
	raw     *stallConn
	release context.CancelCauseFunc

	delivering sync.Mutex

	mu       sync.Mutex
	queue    []batch
	backlog  int
	ended    bool
	overflow bool
	wake     chan struct{}
	room     chan struct{}
}

type batch struct {
	proof    gate.Proof
	messages []Message
	size     int
}

func (c *Conn) Send(proof gate.Proof, messages ...Message) error {
	if proof == nil {
		return &gate.Refusal{Reason: gate.NoGate}
	}
	b := batch{proof: proof, messages: messages}
	for _, m := range messages {
		b.size += len(m.Data) + frameOverhead
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.ended {
		return ErrEnded
	}
	defer c.poke()
	if c.backlog > c.config.MaxBacklog {
		c.ended, c.overflow, c.queue = true, true, nil
		c.roomLocked()
		c.raw.limit.Store(int64(c.config.Linger))
		_ = c.raw.SetWriteDeadline(time.Now().Add(c.config.Linger))
		return ErrBacklog
	}
	c.backlog += b.size
	c.queue = append(c.queue, b)
	return nil
}

func (c *Conn) Drained(ctx context.Context, limit int) error {
	for {
		c.mu.Lock()
		ended, room := c.ended, c.room
		under := c.backlog <= limit
		c.mu.Unlock()
		switch {
		case ended:
			return ErrEnded
		case under:
			return nil
		}
		select {
		case <-room:
		case <-ctx.Done():
			return context.Cause(ctx)
		}
	}
}

func (c *Conn) roomLocked() {
	close(c.room)
	c.room = make(chan struct{})
}

func (c *Conn) poke() {
	select {
	case c.wake <- struct{}{}:
	default:
	}
}

type ending struct {
	code   uint16
	reason string
	clean  bool
	say    *websocket.CloseError
}

var cutOff = ending{code: 1006}

func (c *Conn) Run(ctx context.Context, h Handler) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	defer c.release(nil)
	stop := context.AfterFunc(ctx, func() { _ = c.raw.Close() })
	defer stop()
	defer func() { _ = c.ws.CloseNow() }()
	sending, stopSending := context.WithCancel(ctx)
	defer stopSending()
	read, write := make(chan ending, 1), make(chan ending, 1)
	go func() { read <- c.read(ctx, h) }()
	go func() { write <- c.write(ctx, sending) }()

	var end ending
	other := write
	select {
	case end = <-read:
	case end = <-write:
		other = read
	}
	c.mu.Lock()
	c.ended, c.queue = true, nil
	c.roomLocked()
	c.mu.Unlock()
	stopSending()

	linger := time.AfterFunc(c.config.Linger, func() { _ = c.raw.Close() })
	defer linger.Stop()
	said := make(chan struct{})
	go func() {
		defer close(said)
		if end.say != nil {
			_ = c.ws.Close(end.say.Code, end.say.Reason)
		}
	}()
	c.delivering.Lock()
	h.Closed(end.code, end.reason, end.clean)
	c.delivering.Unlock()
	<-said
	_ = c.raw.Close()
	<-other
}

func (c *Conn) read(ctx context.Context, h Handler) ending {
	for {
		kind, data, err := c.ws.Read(ctx)
		var closed websocket.CloseError
		switch {
		case errors.As(err, &closed) && utf8.ValidString(closed.Reason):
			return ending{code: uint16(closed.Code), reason: closed.Reason, clean: true}
		case err != nil:
			return cutOff
		case kind == websocket.MessageText && !utf8.Valid(data):
			return ending{code: 1006, say: &websocket.CloseError{Code: websocket.StatusInvalidFramePayloadData}}
		}
		if err := c.deliver(ctx, h, Message{Kind: Kind(kind), Data: data}); err != nil {
			return cutOff
		}
	}
}

func (c *Conn) deliver(ctx context.Context, h Handler, m Message) error {
	c.delivering.Lock()
	defer c.delivering.Unlock()
	c.mu.Lock()
	ended := c.ended
	c.mu.Unlock()
	if ended {
		return nil
	}
	return h.Message(ctx, m)
}

func (c *Conn) write(ctx, sending context.Context) ending {
	backlog := &websocket.CloseError{Code: websocket.StatusInternalError}
	for {
		c.mu.Lock()
		if len(c.queue) == 0 {
			overflow := c.overflow
			c.mu.Unlock()
			if overflow {
				return ending{code: 1011, reason: ErrBacklog.Error(), say: backlog}
			}
			select {
			case <-c.wake:
				continue
			case <-sending.Done():
				return cutOff
			}
		}
		b := c.queue[0]
		c.queue = c.queue[1:]
		c.mu.Unlock()
		if err := gate.Check(sending, b.proof); err != nil {
			if sending.Err() != nil {
				return cutOff
			}
			return ending{code: 1011, reason: unprovenWrite, clean: true, say: &websocket.CloseError{Code: websocket.StatusInternalError, Reason: unprovenWrite}}
		}
		for _, m := range b.messages {
			if m.Kind == Close {
				if m.Code == 0 {
					return ending{code: 1005, clean: true, say: &websocket.CloseError{Code: websocket.StatusNoStatusRcvd}}
				}
				reason := m.Reason
				for len(reason) > 123 || !utf8.ValidString(reason) {
					reason = reason[:min(len(reason), 123+1)-1]
				}
				return ending{code: m.Code, reason: m.Reason, clean: true, say: &websocket.CloseError{Code: websocket.StatusCode(m.Code), Reason: reason}}
			}
			if c.ws.Write(ctx, websocket.MessageType(m.Kind), m.Data) != nil {
				c.mu.Lock()
				defer c.mu.Unlock()
				if c.overflow {
					return ending{code: 1011, reason: ErrBacklog.Error()}
				}
				return cutOff
			}
		}
		c.mu.Lock()
		c.backlog -= b.size
		c.roomLocked()
		c.mu.Unlock()
	}
}
