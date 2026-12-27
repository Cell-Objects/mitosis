package capturehost

import (
	"context"
	"slices"

	"github.com/Cell-Objects/mitosis-go/go/internal/engine/conn"
	"github.com/Cell-Objects/mitosis-go/go/internal/engine/wire"
	"github.com/Cell-Objects/mitosis-go/go/internal/replica/replicator"
)

type item struct {
	key      key
	seq      uint64
	release  func()
	done     chan struct{}
	settled  bool
	captured replicator.Captured
	err      error
}

func (h *Host) Capture(ctx context.Context, cell string, epoch, seq uint64) (replicator.Captured, error) {
	const op = "capture"
	k := key{cell, epoch}
	release, err := h.enter(ctx, k)
	if err != nil {
		return replicator.Captured{}, h.unanswered(op, k, err)
	}
	it := &item{key: k, seq: seq, release: release, done: make(chan struct{})}
	h.mu.Lock()
	if h.stopped {
		h.mu.Unlock()
		release()
		return replicator.Captured{}, h.unanswered(op, k, h.stopCause())
	}
	h.queue = append(h.queue, it)
	h.mu.Unlock()
	select {
	case h.kick <- struct{}{}:
	default:
	}
	select {
	case <-it.done:
	case <-ctx.Done():
		h.mu.Lock()
		at := slices.Index(h.queue, it)
		if at >= 0 {
			h.queue = slices.Delete(h.queue, at, at+1)
		}
		h.mu.Unlock()
		if at >= 0 {
			h.settle(it, replicator.Captured{}, h.unanswered(op, k, context.Cause(ctx)))
		}
		select {
		case <-it.done:
		default:
			return replicator.Captured{}, h.unanswered(op, k, context.Cause(ctx))
		}
	}
	return it.captured, it.err
}

func (h *Host) settle(it *item, captured replicator.Captured, err error) {
	h.mu.Lock()
	if it.settled {
		h.mu.Unlock()
		return
	}
	it.settled = true
	if h.flying[it.key] == it {
		delete(h.flying, it.key)
	}
	h.mu.Unlock()
	it.captured, it.err = captured, err
	it.release()
	close(it.done)
}

func (h *Host) stopCause() error {
	if isClosed(h.link.Failed()) {
		return replicator.ErrEngineLost
	}
	return errClosed
}

func (h *Host) pump() {
	defer func() {
		h.mu.Lock()
		h.stopped = true
		left := h.queue
		h.queue = nil
		for _, it := range h.flying {
			left = append(left, it)
		}
		h.mu.Unlock()
		for _, it := range left {
			h.settle(it, replicator.Captured{}, h.unanswered("capture", it.key, h.stopCause()))
		}
	}()
	for {
		select {
		case <-h.kick:
		case <-h.ctx.Done():
			return
		case <-h.link.Failed():
			return
		}
		for {
			h.mu.Lock()
			if len(h.queue) == 0 || h.commands >= h.max {
				h.mu.Unlock()
				break
			}
			batch := h.queue
			h.queue = nil
			h.commands++
			items := make([]*wire.CaptureItem, len(batch))
			for i, it := range batch {
				h.flying[it.key] = it
				items[i] = &wire.CaptureItem{Cell: it.key.cell, Epoch: it.key.epoch, Seq: it.seq}
			}
			h.mu.Unlock()
			m := &wire.ToEngine{Msg: &wire.ToEngine_Capture{Capture: &wire.Capture{Items: items}}}
			if _, err := h.link.AskThen(h.ctx, m, func(o conn.Outcome[*wire.FromEngine]) {
				reply, err := conn.SaidOf(o)
				h.captureReplied(batch, reply, err)
			}); err != nil {
				h.captureReplied(batch, nil, err)
			}
		}
	}
}

func (h *Host) captureReplied(batch []*item, reply *wire.FromEngine, err error) {
	h.mu.Lock()
	h.commands--
	h.mu.Unlock()
	select {
	case h.kick <- struct{}{}:
	default:
	}
	if err == nil {
		if refusal := refused("capture", vfsName("command"), reply.GetCaptureReply().GetError()); refusal != nil {
			err = refusal
		}
	}
	if err == nil {
		return
	}
	for _, it := range batch {
		h.settle(it, replicator.Captured{}, h.unanswered("capture", it.key, err))
	}
}

func (h *Host) InvalidDone(cell string, epoch uint64, why error) {
	h.mu.Lock()
	var items []*item
	if it := h.flying[key{cell, epoch}]; it != nil {
		items = append(items, it)
	} else {
		for _, it := range h.flying {
			items = append(items, it)
		}
	}
	h.mu.Unlock()
	for _, it := range items {
		h.settle(it, replicator.Captured{}, h.unanswered("capture", it.key, why))
	}
}

func (h *Host) captureDone(k key, done *wire.CaptureDone) {
	h.mu.Lock()
	it := h.flying[k]
	h.mu.Unlock()
	if it == nil {
		h.log.Debug("a capture answer that nobody waits for", "cell", k.cell, "epoch", k.epoch, "seq", done.GetSeq())
		return
	}
	if err := refused("capture", k, done.GetError()); err != nil {
		if !passes(done.GetError()) {
			err = unreadable{err}
		}
		h.settle(it, replicator.Captured{}, err)
		return
	}
	h.settle(it, replicator.Captured{Seq: done.GetSeq(), Pos: posOf(done.GetPos())}, nil)
}
