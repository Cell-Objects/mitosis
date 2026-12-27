package hub

import (
	"context"
	"errors"
	"io"
	"net"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/gorilla/websocket"

	"github.com/Cell-Objects/mitosis-go/go/internal/line"
	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
	policyline "github.com/Cell-Objects/mitosis-go/go/internal/policy/line"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/schedule"
)

const (
	flushWait = 5 * time.Second
	closeWait = 2 * time.Second
	drainWait = 500 * time.Millisecond
)

func (h *Hub) Serve(ctx context.Context, socket Socket, raw net.Conn) {
	defer func() { _ = raw.Close() }()
	conn, ok := raw.(*Conn)
	if !ok {
		h.options.Log.Error("a WebSocket was given a connection without a handshake", "cell", socket.Cell, "ws_id", socket.ID)
		h.Reject(ctx, socket, "no handshake")
		return
	}
	e, ok := h.attach(socket, conn)
	if !ok {
		_ = conn.ws.WriteControl(websocket.CloseMessage, closePayload(1012, "service restart"), time.Now().Add(drainWait))
		_ = h.options.Events.Closed(ctx, socket, Close{Code: 1006})
		h.options.Events.Detached(socket)
		return
	}
	defer h.detach(e)
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	defer context.AfterFunc(h.ctx, func() { cancel(ErrShutdown) })()
	defer context.AfterFunc(ctx, func() { _ = conn.Close() })()

	p := &pump{hub: h, entry: e, conn: conn, stop: make(chan struct{})}
	var writer sync.WaitGroup
	writer.Go(p.write)
	end := p.read(ctx)
	close(p.stop)
	writer.Wait()
	p.finish(ctx, end)
}

type pump struct {
	hub   *Hub
	entry *entry
	conn  *Conn
	stop  chan struct{}

	sent    *Close
	gaveWay bool
}

func (p *pump) write() {
	for {
		select {
		case <-p.stop:
			return
		default:
		}
		op, data, end, done, ok := p.entry.queue.next()
		if !ok {
			select {
			case <-p.entry.queue.changed:
				continue
			case <-p.stop:
				return
			}
		}
		err := p.writeFrame(op, data)
		done()
		if err != nil {
			_ = p.conn.Close()
			return
		}
		if end != nil {
			p.sent = end
			wait := p.hub.options.CloseWait
			if p.hub.isDraining() {
				wait = drainWait
			}
			_ = p.conn.ws.SetReadDeadline(time.Now().Add(wait))
			return
		}
	}
}

func (p *pump) writeFrame(op opcode, data []byte) error {
	if op == opClose || op == opPong {
		return p.conn.ws.WriteControl(int(op), data, time.Time{})
	}
	return p.conn.ws.WriteMessage(int(op), data)
}

func (p *pump) read(ctx context.Context) Close {
	ws := p.conn.ws
	ws.SetReadLimit(p.hub.options.MaxMessage)
	ws.SetCloseHandler(func(int, string) error { return nil })
	ws.SetPingHandler(func(data string) error {
		p.entry.queue.answerPing([]byte(data))
		return nil
	})
	for {
		if end, over := p.next(ctx); over {
			return end
		}
	}
}

func (p *pump) next(ctx context.Context) (end Close, over bool) {
	socket, ws := p.entry.socket, p.conn.ws
	share := p.hub.options.Unfinished.Begin(func(error) { _ = ws.SetReadDeadline(time.Unix(1, 0)) })
	defer share.End()
	kind, from, err := ws.NextReader()
	var data []byte
	if err == nil {
		data, err = share.ReadAll(from, func() error { return p.hub.options.Events.Room(ctx, socket) })
	}
	var closed *websocket.CloseError
	switch {
	case errors.As(err, &closed) && closed.Code == websocket.CloseAbnormalClosure:
		return Close{Code: 1006}, true
	case errors.As(err, &closed):
		return Close{Code: uint16(closed.Code), Reason: closed.Text, Clean: true}, true
	case errors.Is(err, websocket.ErrReadLimit):
		p.hub.options.Log.Warn("closed a WebSocket over the message limit", "cell", socket.Cell, "ws_id", socket.ID)
		return Close{Code: 1006}, true
	case errors.Is(err, line.ErrNoRoom), errors.Is(err, policyline.OwnLimit{Whose: policyline.GaveWay}):
		p.gaveWay = true
		p.tell(1013, "try again later: the node needs the room of this message")
		return Close{Code: 1006}, true
	case err != nil:
		return Close{Code: 1006}, true
	}
	message := Message{Text: kind == websocket.TextMessage, Data: data}
	if message.Text {
		if !utf8.Valid(data) {
			p.tell(1007, "text is not UTF-8")
			return Close{Code: 1006}, true
		}
		if response, ok := p.hub.autoResponse(socket, message.Data); ok {
			p.entry.queue.add(nil, Frame{Text: true, Data: []byte(response)})
			p.hub.options.AutoResponded(socket)
			return Close{}, false
		}
	}
	if err := p.hub.options.Events.Message(ctx, socket, message); err != nil {
		return Close{Code: 1006}, true
	}
	return Close{}, false
}

func (p *pump) tell(code uint16, why string) {
	_ = p.conn.ws.WriteControl(websocket.CloseMessage, closePayload(code, why), time.Now().Add(p.hub.options.CloseWait))
}

func (p *pump) finish(ctx context.Context, end Close) {
	socket := p.entry.socket
	if socket.Cell == "" {
		p.echo(end)
		if p.sent != nil && !end.Clean {
			end = Close{Code: p.sent.Code, Reason: p.sent.Reason, Clean: true}
		}
	}
	if err := p.hub.options.Events.Closed(ctx, socket, end); err != nil {
		closeDispatchFailed(p.hub.options.Log, socket, err)
	}
	if socket.Cell != "" {
		wait := p.hub.options.FlushWait
		if p.hub.isDraining() {
			wait = 0
		}
		held, stop := context.WithTimeout(ctx, wait)
		if err := p.entry.queue.awaitReleased(held); err != nil && wait > 0 {
			p.hub.options.Log.Warn("gave up waiting for the close handler's frames",
				"scope", logline.Display(socket.Cell), "websocket", socket.ID)
		}
		stop()
		p.flush()
		p.echo(end)
	}
	p.linger()
}

func (p *pump) flush() {
	for p.sent == nil {
		op, data, end, done, ok := p.entry.queue.next()
		if !ok {
			return
		}
		err := p.writeFrame(op, data)
		done()
		if err != nil {
			_ = p.conn.Close()
			return
		}
		p.sent = end
	}
}

func (p *pump) echo(end Close) {
	if p.sent != nil {
		return
	}
	if code := schedule.WebsocketEchoClose(end.Code, end.Clean, false); code.IsSome() {
		_ = p.writeFrame(opClose, closePayload(code.Value, end.Reason))
	}
}

func (p *pump) linger() {
	wait := p.hub.options.CloseWait
	if p.hub.isDraining() {
		wait = drainWait
	}
	half, ok := p.conn.Conn.(interface{ CloseWrite() error })
	if !ok || half.CloseWrite() != nil || p.conn.ws.SetReadDeadline(time.Now().Add(wait)) != nil {
		return
	}
	for {
		if _, _, err := p.conn.ws.NextReader(); err != nil {
			break
		}
	}
	if p.gaveWay {
		_, _ = io.Copy(io.Discard, p.conn.Conn)
	}
}
