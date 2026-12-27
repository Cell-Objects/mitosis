package cellcall

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/peerauth"
	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
	"github.com/Cell-Objects/mitosis-go/go/internal/peertunnel"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/httpstatus"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/parts"
)

const (
	abortPrefix    = "/peer/abort/"
	abortTimeout   = 2 * time.Second
	maxAbortAnswer = 4 << 10
)

type Aborter struct {
	o AborterOptions

	mu     sync.Mutex
	closed bool
	sent   sync.WaitGroup
}

type AborterOptions struct {
	Ask peerauth.Asker
	Log *slog.Logger
}

func NewAborter(o AborterOptions) *Aborter {
	parts.Must(o.Ask)
	return &Aborter{o: o}
}

func (a *Aborter) Close() {
	a.mu.Lock()
	a.closed = true
	a.mu.Unlock()
	a.sent.Wait()
}

type armedAbort struct {
	aborter *Aborter
	ctx     context.Context
	stop    func() bool
	peer    peertunnel.Peer
	scope   string
	id      peertunnel.RequestID
	once    sync.Once
	head    atomic.Bool
}

func (a *armedAbort) answered() { a.head.Store(true) }

func (a *Aborter) arm(ctx context.Context, peer peertunnel.Peer, scope string, id peertunnel.RequestID) *armedAbort {
	armed := &armedAbort{aborter: a, ctx: ctx, peer: peer, scope: scope, id: id}
	armed.stop = context.AfterFunc(ctx, func() { armed.send(context.Cause(ctx)) })
	return armed
}

func (a *armedAbort) disarm() {
	a.once.Do(func() {})
	a.stop()
}

func (a *armedAbort) fire(cause error) {
	a.send(cause)
	a.stop()
}

func (a *armedAbort) send(cause error) {
	a.once.Do(func() {
		a.aborter.mu.Lock()
		defer a.aborter.mu.Unlock()
		if !a.aborter.closed {
			phase := "response_head"
			if a.head.Load() {
				phase = "response_body"
			}
			a.aborter.sent.Go(func() { a.aborter.send(a.peer, a.scope, a.id, cause, phase) })
		}
	})
}

const (
	causeDisconnected = "disconnected"
	causeAborted      = "aborted"
	causeShutdown     = "shutdown"
)

func causeName(cause error) string {
	switch {
	case errors.Is(cause, ErrAborted):
		return causeAborted
	case errors.Is(cause, ErrShutdown):
		return causeShutdown
	}
	return causeDisconnected
}

func AbortCause(query string) error {
	values, err := url.ParseQuery(query)
	if err == nil && values.Get("cause") == causeAborted {
		return ErrAborted
	}
	return ErrDisconnected
}

func escape(text string) string {
	var escaped strings.Builder
	for i := 0; i < len(text); i++ {
		if c := text[i]; c >= '0' && c <= '9' || c|0x20 >= 'a' && c|0x20 <= 'z' {
			escaped.WriteByte(c)
		} else {
			fmt.Fprintf(&escaped, "%%%02X", c)
		}
	}
	return escaped.String()
}

func (a *Aborter) send(peer peertunnel.Peer, scope string, id peertunnel.RequestID, cause error, phase string) {
	ctx, cancel := context.WithTimeout(context.Background(), abortTimeout)
	defer cancel()
	err := a.post(ctx, peer, abortPrefix+escape(scope)+"/"+id.String()+"?cause="+causeName(cause))
	traceAbort(peer, scope, id, causeName(cause), err)
	node, cell := logline.Display(peer.Node), logline.Display(scope)
	switch {
	case err != nil && errors.Is(ctx.Err(), context.DeadlineExceeded):
		a.o.Log.Debug("timed out propagating a disconnected caller to the cell owner", "event", "peer_fetch_abort_timed_out",
			"node", node, "scope", cell)
	case err != nil:
		a.o.Log.Debug("could not propagate a disconnected caller to the cell owner", "event", "peer_fetch_abort_failed",
			"node", node, "scope", cell, logline.Error(err))
	default:
		a.o.Log.Debug("propagated a disconnected caller to the cell owner", "event", "peer_fetch_abort_sent",
			"node", node, "scope", cell, "request_id", logline.Display(id.String()), "phase", phase, "cause", causeName(cause))
	}
}

func (a *Aborter) post(ctx context.Context, peer peertunnel.Peer, target string) error {
	served, err := a.o.Ask.Ask(ctx, peerauth.Target{Node: peer.Node, Addr: peer.Addr}, target, nil, maxAbortAnswer)
	if err == nil && (served.Status < 200 || served.Status > 299) {
		err = fmt.Errorf("peer abort failed with %s", httpstatus.Display(served.Status))
	}
	return err
}
