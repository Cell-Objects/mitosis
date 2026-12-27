package queue

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/cellhost"
	"github.com/Cell-Objects/mitosis-go/go/internal/engine/wire"
	"github.com/Cell-Objects/mitosis-go/go/internal/enginecalls/hold"
	"github.com/Cell-Objects/mitosis-go/go/internal/ingress/cellcall"
	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
	"github.com/Cell-Objects/mitosis-go/go/internal/peertunnel"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/parts"
	"github.com/Cell-Objects/mitosis-go/go/internal/trace"
)

const (
	SettleURL = "https://queue.cellobjects.internal/__qSettle"
	NotRunURL = "https://queue.cellobjects.internal/__qNotRun"
)

type Consumers interface {
	Deliver(ctx context.Context, queue string, generation uint64, script string, batch *wire.QueueMessages) Delivery
}

type Delivery interface {
	isDelivery()
}

type Ran struct {
	Result *wire.QueueDispatchResult
}

type NotRun struct {
	Err        error
	Why        Why
	RetryDelay time.Duration
}

type Why int

const (
	Capacity Why = iota
	Swap
	Broken
)

func (w Why) String() string {
	switch w {
	case Capacity:
		return "capacity"
	case Swap:
		return "swap"
	case Broken:
		return "broken"
	}
	return "Why(" + strconv.Itoa(int(w)) + ")"
}

type Lost struct {
	Err error
}

func (Ran) isDelivery()    {}
func (NotRun) isDelivery() {}
func (Lost) isDelivery()   {}

type Cells interface {
	Fetch(ctx context.Context, call *cellcall.Call) (*cellcall.Response, error)
}

type Options struct {
	Consumers        Consumers `required:"delivers a batch to the consumer Worker"`
	Cells            Cells     `required:"reaches the queue's own cell"`
	Gate             hold.Gate `required:"holds a message until the sender's saves are safe"`
	MaxInFlight      int
	Timeout          time.Duration
	Pause            time.Duration
	SwapGrace        time.Duration    `optional:"no grace: a batch that finds no consumer is left to its lease at once"`
	CannotStartDelay time.Duration    `optional:"a batch whose consumer cannot start waits only for the consumer's own retry_delay"`
	Now              func() time.Time `optional:"time.Now"`
	Log              *slog.Logger
	NameOf           func(cell, script string) string `optional:"the log says the id"`
}

type Dispatcher struct {
	options Options
	ctx     context.Context
	cancel  context.CancelFunc
	slots   chan struct{}

	mu      sync.Mutex
	leaving bool
	running sync.WaitGroup
	held    map[string]*holding
	busy    atomic.Int64
}

type holding struct {
	since, last, told time.Time
	swapped           time.Time
}

const (
	heldTold      = time.Minute
	heldForgotten = 10 * time.Minute
)

func Register(host *cellhost.Host, options Options) *Dispatcher {
	parts.Must(options)
	if options.Log == nil {
		options.Log = slog.Default()
	}
	if options.MaxInFlight <= 0 {
		options.MaxInFlight = 1024
	}
	if options.Timeout <= 0 {
		options.Timeout = 15 * time.Minute
	}
	if options.Pause <= 0 {
		options.Pause = time.Second
	}
	if options.Now == nil {
		options.Now = time.Now
	}
	d := &Dispatcher{options: options, slots: make(chan struct{}, options.MaxInFlight), held: map[string]*holding{}}
	d.ctx, d.cancel = context.WithCancel(context.Background())
	host.HandleRequests(cellhost.KindQueueDispatch, cellhost.RequestFunc(d.serve))
	return d
}

func (d *Dispatcher) Leave() {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.leaving = true
}

func (d *Dispatcher) Close() {
	d.Leave()
	d.cancel()
	d.running.Wait()
}

func (d *Dispatcher) Busy() int { return int(d.busy.Load()) }

func (d *Dispatcher) serve(ctx context.Context, r *cellhost.Request) {
	d.busy.Add(1)
	defer d.busy.Add(-1)
	m := r.Message.GetQueueDispatch()
	reply := func(fault *wire.Error) {
		outcome := "taken"
		if fault != nil {
			outcome = "refused"
		}
		traceDecision(r, "egress.queue.dispatch", outcome, fault, slog.String("queue", m.GetBatch().GetQueue()),
			slog.String("script", m.GetScript()), slog.String("lease", m.GetLeaseId()))
		_ = r.Reply(&wire.ToEngine{Msg: &wire.ToEngine_QueueDispatchReply{QueueDispatchReply: &wire.QueueDispatchReply{Error: fault}}})
	}
	switch {
	case r.Cell() == "":
		reply(&wire.Error{Kind: wire.ErrorKind_ERROR_KIND_INVALID_ARGUMENT, Message: "only a queue cell dispatches a batch"})
		return
	case m.GetBatch() == nil || m.GetScript() == "" || m.GetLeaseId() == "":
		reply(&wire.Error{Kind: wire.ErrorKind_ERROR_KIND_INVALID_ARGUMENT, Message: "the dispatch names no batch, consumer or lease"})
		return
	}
	if ticket := m.GetTicket(); ticket != nil {
		if fault := hold.Check(ctx, d.options.Gate, r, ticket); fault != nil {
			reply(fault)
			return
		}
	}
	select {
	case d.slots <- struct{}{}:
	default:
		const full = "too many queue batches are being delivered"
		d.hold(d.logOf(r.Cell(), m), r.Cell(), m, full, false)
		reply(&wire.Error{Kind: wire.ErrorKind_ERROR_KIND_NODE_PRESSURED, Message: full})
		return
	}
	defer func() { <-d.slots }()
	d.mu.Lock()
	if d.leaving {
		d.mu.Unlock()
		reply(&wire.Error{Kind: wire.ErrorKind_ERROR_KIND_SHUTTING_DOWN, Message: "the node is shutting down"})
		return
	}
	d.running.Add(1)
	d.mu.Unlock()
	defer d.running.Done()
	reply(nil)
	delivering, cancel := context.WithTimeout(d.ctx, d.options.Timeout)
	defer cancel()
	d.deliver(delivering, r.Cell(), m)
}

type settlement struct {
	LeaseID       string    `json:"leaseId"`
	Leases        []lease   `json:"leases"`
	Outcome       string    `json:"outcome"`
	Error         *string   `json:"error"`
	AckAll        bool      `json:"ackAll"`
	RetryBatch    retryAll  `json:"retryBatch"`
	ExplicitAcks  []string  `json:"explicitAcks"`
	RetryMessages []retried `json:"retryMessages"`
}

type lease struct {
	MessageID  string `json:"message_id"`
	Seq        int64  `json:"seq"`
	Generation uint64 `json:"generation"`
}

type retryAll struct {
	Retry        bool   `json:"retry"`
	DelaySeconds *int32 `json:"delaySeconds"`
}

type retried struct {
	MsgID        string `json:"msgId"`
	DelaySeconds *int32 `json:"delaySeconds"`
}

func settle(m *wire.QueueDispatch, result *wire.QueueDispatchResult) ([]byte, error) {
	body := settlement{
		LeaseID: m.GetLeaseId(), Leases: leasesOf(m), Outcome: "ok", Error: result.ExceptionMessage, AckAll: result.GetAckAll(),
		RetryBatch:   retryAll{Retry: result.GetRetryAll(), DelaySeconds: result.RetryAllDelaySeconds},
		ExplicitAcks: append([]string{}, result.GetExplicitAcks()...), RetryMessages: []retried{},
	}
	if result.GetException() {
		body.Outcome = "exception"
	}
	for _, retry := range result.GetRetryMessages() {
		body.RetryMessages = append(body.RetryMessages, retried{MsgID: retry.GetMsgId(), DelaySeconds: retry.DelaySeconds})
	}
	return json.Marshal(body)
}

type unrun struct {
	LeaseID string  `json:"leaseId"`
	Leases  []lease `json:"leases"`
}

func leasesOf(m *wire.QueueDispatch) []lease {
	leases := []lease{}
	for _, ref := range m.GetLeases() {
		leases = append(leases, lease{MessageID: ref.GetMessageId(), Seq: ref.GetSeq(), Generation: ref.GetGeneration()})
	}
	return leases
}

func (d *Dispatcher) logOf(cell string, m *wire.QueueDispatch) *slog.Logger {
	script := m.GetScript()
	if d.options.NameOf != nil {
		script = d.options.NameOf(cell, script)
	}
	return d.options.Log.With("cell", cell, "queue", m.GetBatch().GetQueue(), "script", script)
}

func (d *Dispatcher) deliver(ctx context.Context, cell string, m *wire.QueueDispatch) {
	log := d.logOf(cell, m)
	lost := func(err error) {
		traceDecision(nil, "egress.queue.deliver", "failed", nil, trace.Cell(cell), slog.String("err", err.Error()))
		log.Warn("Queue dispatch failed; its lease will expire", "event", "queue_dispatch_failed", logline.Error(err))
	}
	switch delivery := d.options.Consumers.Deliver(ctx, cell, m.GetGeneration(), m.GetScript(), m.GetBatch()).(type) {
	case NotRun:
		d.notRun(ctx, log, cell, m, delivery)
	case Lost:
		d.found(cell)
		lost(delivery.Err)
	case Ran:
		d.release(cell)
		if delivery.Result == nil {
			lost(errors.New("the consumer answered nothing"))
			return
		}
		body, err := settle(m, delivery.Result)
		if err != nil {
			log.Warn("Queue settlement could not be written; its lease will expire", "event", "queue_settle_failed", logline.Error(err))
			return
		}
		status, err := d.post(ctx, cell, SettleURL, body)
		if err != nil {
			log.Warn("Queue settlement routing failed; its lease will expire", "event", "queue_settle_failed", logline.Error(err))
			return
		}
		traceDecision(nil, "egress.queue.settle", "sent", nil, trace.Cell(cell), trace.Out(delivery.Result))
		if !accepted(status) {
			refused(log, status)
		}
	}
}

func (d *Dispatcher) notRun(ctx context.Context, log *slog.Logger, cell string, m *wire.QueueDispatch, notRun NotRun) {
	traceDecision(nil, "egress.queue.deliver", "not_run", nil, trace.Cell(cell), slog.String("why", notRun.Why.String()),
		slog.String("err", notRun.Err.Error()))
	switch notRun.Why {
	case Capacity:
		d.found(cell)
		d.hold(log, cell, m, notRun.Err.Error(), false)
		d.giveBack(ctx, log, cell, m)
	case Swap:
		if d.hold(log, cell, m, notRun.Err.Error(), true) {
			d.giveBack(ctx, log, cell, m)
			return
		}
		log.Warn("Queue batch found no consumer for longer than the grace; its lease will expire and use up a try",
			"event", "queue_consumer_missing", "grace", d.options.SwapGrace, logline.Error(notRun.Err))
	case Broken:
		d.found(cell)
		delay := max(d.options.CannotStartDelay, notRun.RetryDelay)
		log.Warn("Queue consumer cannot start; the batch uses up a try", "event", "queue_consumer_broken", "retry_in", delay,
			logline.Error(notRun.Err))
		d.failTry(ctx, log, cell, m, notRun.Err, delay)
	}
}

func (d *Dispatcher) hold(log *slog.Logger, cell string, m *wire.QueueDispatch, reason string, swap bool) (free bool) {
	now := d.options.Now()
	d.mu.Lock()
	h := d.held[cell]
	if h == nil {
		for other, old := range d.held {
			if now.Sub(old.last) > heldForgotten {
				delete(d.held, other)
			}
		}
		h = &holding{}
		d.held[cell] = h
	}
	if h.since.IsZero() {
		h.since = now
	}
	h.last = now
	free = true
	if swap {
		if h.swapped.IsZero() {
			h.swapped = now
		}
		free = now.Sub(h.swapped) < d.options.SwapGrace
	}
	tell := free && (h.told.IsZero() || now.Sub(h.told) >= heldTold)
	if tell {
		h.told = now
	}
	since := h.since
	d.mu.Unlock()
	if tell {
		args := []any{"event", "queue_held", "reason", reason, "held_for", now.Sub(since).Round(time.Second)}
		if metrics := m.GetBatch().GetMetrics(); metrics != nil && metrics.OldestMessageTimestampMs != nil {
			args = append(args, "oldest_message_age", now.Sub(time.UnixMilli(metrics.GetOldestMessageTimestampMs())).Round(time.Second))
		}
		log.Warn("a Queue is held: its batches find no place or no consumer, and use up no try", args...)
	}
	return free
}

func (d *Dispatcher) release(cell string) {
	d.mu.Lock()
	if h := d.held[cell]; h != nil {
		h.since, h.swapped = time.Time{}, time.Time{}
	}
	d.mu.Unlock()
}

func (d *Dispatcher) found(cell string) {
	d.mu.Lock()
	if h := d.held[cell]; h != nil {
		h.swapped = time.Time{}
	}
	d.mu.Unlock()
}

func (d *Dispatcher) failTry(ctx context.Context, log *slog.Logger, cell string, m *wire.QueueDispatch, why error, delay time.Duration) {
	text := why.Error()
	seconds := int32(min((delay+time.Second-1)/time.Second, maxRetryDelay))
	body, err := json.Marshal(settlement{LeaseID: m.GetLeaseId(), Leases: leasesOf(m), Outcome: "exception", Error: &text,
		RetryBatch: retryAll{Retry: true, DelaySeconds: &seconds}, ExplicitAcks: []string{}, RetryMessages: []retried{}})
	if err == nil {
		var status int
		if status, err = d.post(ctx, cell, SettleURL, body); err == nil {
			traceDecision(nil, "egress.queue.settle", "failed_try", nil, trace.Cell(cell))
			if !accepted(status) {
				refused(log, status)
			}
			return
		}
	}
	log.Warn("Queue settlement routing failed; its lease will expire", "event", "queue_settle_failed", logline.Error(err))
}

const giveBackTries = 6

func (d *Dispatcher) giveBack(ctx context.Context, log *slog.Logger, cell string, m *wire.QueueDispatch) {
	body, err := json.Marshal(unrun{LeaseID: m.GetLeaseId(), Leases: leasesOf(m)})
	if err == nil {
		for pause, try := d.options.Pause, 1; ; pause, try = 2*pause, try+1 {
			var status int
			status, err = d.post(ctx, cell, NotRunURL, body)
			switch {
			case err != nil:
			case accepted(status):
				traceDecision(nil, "egress.queue.settle", "not_run", nil, trace.Cell(cell))
				return
			case status == http.StatusConflict:
				log.Warn("Queue batch could not be given back: its lease no longer stands", "event", "queue_give_back_stale",
					"status", status)
				return
			default:
				err = fmt.Errorf("the queue cell answered %d", status)
			}
			if try == giveBackTries || !wait(ctx, pause) {
				break
			}
		}
	}
	log.Warn("a Queue batch that did not run could not be given back; its lease will expire and use up a try",
		"event", "queue_settle_failed", logline.Error(err))
}

func wait(ctx context.Context, pause time.Duration) bool {
	timer := time.NewTimer(pause)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-ctx.Done():
		return false
	}
}

const maxRetryDelay = 86_400

func accepted(status int) bool { return status >= 200 && status <= 299 }

func refused(log *slog.Logger, status int) {
	if status == http.StatusConflict {
		log.Warn("Queue settlement was refused: its lease no longer stands", "event", "queue_settle_refused", "status", status)
		return
	}
	log.Warn("Queue settlement was refused; its lease will expire", "event", "queue_settle_refused", "status", status)
}

func (d *Dispatcher) post(ctx context.Context, cell, url string, body []byte) (int, error) {
	response, err := d.options.Cells.Fetch(ctx, &cellcall.Call{
		Scope: cell, Method: http.MethodPost, URL: url,
		Header: http.Header{"Content-Type": {"application/json"}}, Body: peertunnel.Body{Bytes: body},
	})
	if err != nil {
		traceDecision(nil, "egress.queue.settle", "failed", nil, trace.Cell(cell), slog.String("err", err.Error()))
		return 0, err
	}
	response.Close()
	return response.Status, nil
}
