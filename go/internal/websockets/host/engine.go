package host

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/cellhost"
	"github.com/Cell-Objects/mitosis-go/go/internal/engine/conn"
	"github.com/Cell-Objects/mitosis-go/go/internal/engine/wire"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
	wshub "github.com/Cell-Objects/mitosis-go/go/internal/websockets/hub"
)

var (
	errUngated = errors.New("the engine sent WebSocket frames that nothing gates")
	errFacet   = errors.New("a facet's WebSocket frames are not supported yet")
)

func (h *Host) onStarted(_ context.Context, e *cellhost.Event) {
	h.mu.Lock()
	ev := h.events[e.Message.GetReqId()]
	h.mu.Unlock()
	if ev != nil && ev.cell == e.Message.GetCell() {
		ev.start()
	}
}

func (h *Host) onState(_ context.Context, e *cellhost.Event) {
	cell, state := e.Message.GetCell(), e.Message.GetWsState()
	if cell == "" || state.GetWsId() == 0 || state.GetWsId()>>63 != 0 {
		h.refuse(e, "a WebSocket state names no socket of a cell")
		return
	}
	id, v := state.GetWsId(), versionOf(state.GetVersion())
	if !ofThisEpoch(v, e.Message.GetEpoch()) {
		h.refuse(e, "a WebSocket state's version names another epoch than its message")
		return
	}
	h.mu.Lock()
	sock := h.sockets[id]
	if sock == nil && h.detached[id] == e.Node {
		h.mu.Unlock()
		h.late.Add(1)
		h.log.Debug("dropped the state of a WebSocket that ended", "event", "wshost_late_state", "cell", cell, "ws_id", id)
		return
	}
	if sock != nil && sock.node != nil && sock.node != e.Node {
		h.mu.Unlock()
		h.late.Add(1)
		h.log.Debug("dropped the state of a WebSocket from an engine that no longer holds it", "event", "wshost_late_state",
			"cell", cell, "ws_id", id)
		return
	}
	if sock != nil && stale(v, sock.version) {
		h.mu.Unlock()
		return
	}
	if sock == nil {
		sock = &socket{id: id, cell: cell, room: make(chan struct{})}
		h.sockets[id] = sock
		if !h.closed {
			sock.expiry = time.AfterFunc(h.opts.Unclaimed, func() {
				h.mu.Lock()
				unclaimed := h.sockets[id] == sock && !sock.attached && !sock.lost && !h.closed
				hibernatable := sock.hibernatable
				h.mu.Unlock()
				if unclaimed {
					h.work.Go(func() {
						h.hub.Reject(h.ctx, wshub.Socket{ID: id, Cell: cell, Hibernatable: hibernatable},
							"no client took the WebSocket")
					})
				}
			})
		}
	}
	if sock.cell != cell || sock.lost {
		h.mu.Unlock()
		h.refuse(e, "a WebSocket state names a socket of another cell, or one that is gone")
		return
	}
	sock.node, sock.adopt, sock.version = e.Node, false, v
	sock.tags, sock.attachment, sock.hibernatable = state.GetTags(), state.Attachment, state.GetHibernatable()
	h.mu.Unlock()
}

func (h *Host) onAutoResponse(_ context.Context, e *cellhost.Event) {
	cell, pair := e.Message.GetCell(), e.Message.GetWsAutoResponse()
	if cell == "" {
		h.refuse(e, "an automatic response names no cell")
		return
	}
	set := pair.Request != nil && pair.Response != nil
	if !set && (pair.Request != nil || pair.Response != nil) {
		h.refuse(e, "an automatic response has a request or a response, not both")
		return
	}
	v := versionOf(pair.GetVersion())
	if !ofThisEpoch(v, e.Message.GetEpoch()) {
		h.refuse(e, "an automatic response's version names another epoch than its message")
		return
	}
	h.mu.Lock()
	if current := h.engines[cell]; current != nil && current != e.Node {
		h.mu.Unlock()
		h.late.Add(1)
		h.log.Debug("dropped an automatic response from an engine that no longer runs the cell", "event", "wshost_late_state",
			"cell", cell)
		return
	}
	if stale(v, h.autoVersion[cell]) {
		h.mu.Unlock()
		return
	}
	h.autoVersion[cell] = v
	if set {
		h.auto[cell] = pair
	} else {
		delete(h.auto, cell)
	}
	h.mu.Unlock()
	if set {
		h.hub.SetAutoResponse(cell, pair.GetRequest(), pair.GetResponse())
	} else {
		h.hub.ClearAutoResponse(cell)
	}
}

func (h *Host) onOut(ctx context.Context, e *cellhost.Event) {
	m, out := e.Message, e.Message.GetWsOut()
	cell := m.GetCell()
	if why := malformed(out); why != "" {
		h.invalidOut(e.Node, m, why)
		return
	}
	if cell == "" {
		h.workerOut(ctx, e, out)
		return
	}
	frames, err := h.frames(ctx, e, out)
	batch := h.hub.Hold(frames)
	if big := (*tooBig)(nil); errors.As(err, &big) {
		h.hub.Close(big.id, 1009, big.Error())
		err = nil
	}
	switch {
	case err != nil:
		batch.Release(err)
	case out.GetFacet() != nil:
		batch.Release(errFacet)
	case out.GetTicket() != nil:
		ticket, err := h.opts.Host.EventTicket(e, out.GetTicket())
		if err != nil {
			batch.Release(err)
			return
		}
		gating, done := h.until(e.Node)
		h.work.Go(func() {
			defer done()
			batch.Release(h.opts.Cells.Gate(gating, cell, ticket))
		})
	default:
		h.mu.Lock()
		ev := h.events[m.GetReqId()]
		pending := ev != nil && ev.cell == cell && !ev.answered
		if pending {
			ev.batches = append(ev.batches, batch)
		}
		h.mu.Unlock()
		if !pending {
			h.log.Warn("refused WebSocket frames without a ticket", "event", "wshost_ungated_frames", "cell", cell, "req_id", m.GetReqId())
			batch.Release(errUngated)
		}
	}
}

func (h *Host) frames(ctx context.Context, e *cellhost.Event, out *wire.WsOut) ([]wshub.Addressed, error) {
	cell := e.Message.GetCell()
	owner := conn.Owner{Cell: cell, Epoch: e.Message.GetEpoch(), ReqID: e.Message.GetReqId()}
	frames := make([]wshub.Addressed, 0, len(out.GetFrames()))
	var failure error
	for _, f := range out.GetFrames() {
		h.mu.Lock()
		sock := h.sockets[f.GetWsId()]
		ours := sock != nil && sock.cell == cell && sock.node == e.Node && !sock.lost &&
			sock.worker == (cell == "") && (!sock.worker || sock.req == e.Message.GetReqId() && !sock.ended)
		late := sock == nil && h.detached[f.GetWsId()] == e.Node
		if ours && f.GetClose() != nil {
			sock.closeSent = true
		}
		h.mu.Unlock()
		var frame wshub.Frame
		switch kind := f.GetKind().(type) {
		case *wire.WsFrame_Text:
			frame = wshub.Frame{Text: true, Data: []byte(kind.Text)}
		case *wire.WsFrame_Binary:
			frame = wshub.Frame{Data: kind.Binary}
		case *wire.WsFrame_Close:
			code := uint16(0)
			if c := kind.Close.GetCode(); c <= 0xffff {
				code = uint16(c)
			}
			frame = wshub.Frame{Close: &wshub.Close{Code: code, Reason: kind.Close.GetReason()}}
		case *wire.WsFrame_Large:
			if !ours || failure != nil {
				cancelStream(e.Node, kind.Large.GetStream(), owner)
				break
			}
			data, err := h.readLarge(ctx, e.Node, kind.Large.GetStream(), owner)
			if big := (*tooBig)(nil); errors.As(err, &big) {
				big.id = f.GetWsId()
			}
			if err != nil {
				failure = err
				continue
			}
			frame = wshub.Frame{Text: kind.Large.GetText(), Data: data}
		default:
			ours = false
		}
		if late {
			h.late.Add(1)
			continue
		}
		if !ours {
			h.dropped.Add(1)
			h.log.Warn("dropped a WebSocket frame for a socket the engine may not name", "event", "wshost_frame_dropped",
				"cell", cell, "ws_id", f.GetWsId())
			continue
		}
		frames = append(frames, wshub.Addressed{ID: f.GetWsId(), Frame: frame})
	}
	return frames, failure
}

func malformed(out *wire.WsOut) string {
	for _, f := range out.GetFrames() {
		switch kind := f.GetKind().(type) {
		case *wire.WsFrame_Text, *wire.WsFrame_Binary, *wire.WsFrame_Large:
		case *wire.WsFrame_Close:
			if kind.Close.GetCode() > 0xffff {
				return fmt.Sprintf("a close code of %d", kind.Close.GetCode())
			}
		default:
			return "a frame of no kind this node knows"
		}
	}
	return ""
}

func (h *Host) invalidOut(node *conn.Node, m *wire.FromEngine, why string) {
	cell, req, out := m.GetCell(), m.GetReqId(), m.GetWsOut()
	owner := conn.Owner{Cell: cell, Epoch: m.GetEpoch(), ReqID: req}
	named := map[uint64]bool{}
	for _, f := range out.GetFrames() {
		named[f.GetWsId()] = true
		if large := f.GetLarge(); large != nil {
			cancelStream(node, large.GetStream(), owner)
		}
	}
	h.mu.Lock()
	var closing, all []uint64
	for id, sock := range h.sockets {
		ofThis := sock.node == node && !sock.lost && sock.cell == cell &&
			(cell != "" && !sock.worker || cell == "" && sock.worker && sock.req == req)
		if !ofThis {
			continue
		}
		all = append(all, id)
		if named[id] {
			closing = append(closing, id)
		}
	}
	h.mu.Unlock()
	if len(closing) == 0 && cell != "" {
		closing = all
	}
	h.invalid.Add(1)
	h.dropped.Add(uint64(len(out.GetFrames())))
	h.log.Warn("the engine sent a malformed WebSocket message", "event", "wshost_invalid_frames", "cell", cell,
		"req_id", req, "reason", why, "closed", len(closing))
	for _, id := range closing {
		h.hub.Close(id, 1011, "the engine sent a malformed WebSocket message")
	}
}

func (h *Host) InvalidOut(node *conn.Node, m *wire.FromEngine, why error) {
	h.invalidOut(node, m, why.Error())
}

func (h *Host) Invalid() uint64 { return h.invalid.Load() }

type tooBig struct {
	id   uint64
	size int64
}

func (e *tooBig) Error() string {
	return fmt.Sprintf("message too big: %d bytes, and cellobjects sends at most %d", e.size, maxLarge)
}

func (h *Host) readLarge(ctx context.Context, node *conn.Node, handle uint64, owner conn.Owner) ([]byte, error) {
	stream, err := node.Claim(handle, owner)
	if err != nil {
		return nil, fmt.Errorf("a WebSocket message stream: %w", err)
	}
	if n := stream.Length(); n < 0 || n > maxLarge {
		stream.Cancel(wire.StreamCode_STREAM_CODE_LIMIT)
		return nil, &tooBig{size: n}
	}
	data := make([]byte, 0, stream.Length())
	for {
		chunk, err := stream.Next(ctx)
		switch {
		case outcome.Ended(err):
			return data, nil
		case err != nil:
			stream.Cancel(wire.StreamCode_STREAM_CODE_CANCELLED)
			return nil, fmt.Errorf("a WebSocket message stream: %w", err)
		}
		data = append(data, chunk.Data...)
		chunk.Release()
	}
}

func cancelStream(node *conn.Node, handle uint64, owner conn.Owner) {
	_ = node.Refuse(handle, owner, wire.StreamCode_STREAM_CODE_CANCELLED)
}

func (h *Host) refuse(e *cellhost.Event, why string) {
	h.dropped.Add(1)
	h.log.Warn("dropped an engine's WebSocket event", "event", "wshost_event_dropped",
		"cell", e.Message.GetCell(), "req_id", e.Message.GetReqId(), "reason", why)
}
