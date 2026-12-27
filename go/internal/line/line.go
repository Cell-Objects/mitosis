package line

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptrace"
	"os"
	"sync"
	"syscall"
	"time"

	policyline "github.com/Cell-Objects/mitosis-go/go/internal/policy/line"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
)

type Control func(ctx context.Context, network, address string, raw syscall.RawConn) error

func Dialer(reach time.Duration, p policyline.Probes, control Control) *net.Dialer {
	return &net.Dialer{Timeout: reach, KeepAliveConfig: keepAlive(p), ControlContext: func(ctx context.Context, network, address string, raw syscall.RawConn) error {
		if control != nil {
			if err := control(ctx, network, address, raw); err != nil {
				return err
			}
		}
		return unacked(p, raw)
	}}
}

func ListenConfig(p policyline.Probes) *net.ListenConfig {
	return &net.ListenConfig{KeepAliveConfig: keepAlive(p), Control: func(_, _ string, raw syscall.RawConn) error { return unacked(p, raw) }}
}

func Listen(ctx context.Context, network, address string, p policyline.Probes) (net.Listener, error) {
	return ListenConfig(p).Listen(ctx, network, address)
}

func keepAlive(p policyline.Probes) net.KeepAliveConfig {
	return net.KeepAliveConfig{Enable: true, Idle: p.Idle, Interval: p.Every, Count: p.Count}
}

func unacked(p policyline.Probes, raw syscall.RawConn) error {
	if p.Unacked <= 0 {
		return nil
	}
	return SetUnacked(raw, p.Unacked)
}

func SetUnacked(raw syscall.RawConn, d time.Duration) error {
	var set error
	err := raw.Control(func(fd uintptr) { set = setUnacked(fd, d) })
	if err != nil {
		return err
	}
	return set
}

func SinceData(raw syscall.RawConn) time.Duration {
	var d time.Duration
	if err := raw.Control(func(fd uintptr) { d = sinceData(fd) }); err != nil {
		return 0
	}
	return d
}

func Server(head, idle time.Duration) *http.Server {
	return &http.Server{ReadHeaderTimeout: head, IdleTimeout: idle}
}

const MaxAnswerHead = 400 << 10

func Transport(idle time.Duration) *http.Transport {
	return &http.Transport{IdleConnTimeout: idle}
}

func Pings(config *http.HTTP2Config, ping, answer time.Duration) *http.HTTP2Config {
	config.SendPingTimeout, config.PingTimeout = ping, answer
	return config
}

func Of(ctx context.Context, err error) policyline.End {
	var end policyline.End
	if errors.As(context.Cause(ctx), &end) {
		return end
	}
	if err == nil {
		return nil
	}
	if errors.As(err, &end) {
		return end
	}
	return classify(err)
}

func classify(err error) policyline.End {
	switch {
	case errors.Is(err, syscall.ETIMEDOUT):
		return policyline.LineDead{By: policyline.KeepAlive, Err: err}
	case errors.Is(err, syscall.ECONNRESET), errors.Is(err, syscall.EPIPE), outcome.Ended(err), errors.Is(err, io.ErrUnexpectedEOF):
		return policyline.PeerHungUp{Err: err}
	case errors.Is(err, context.Canceled):
		return policyline.CallerGone{How: policyline.Aborted}
	}
	return nil
}

func Cause(text string, end policyline.End, is ...error) error {
	return &cause{text: text, unwrap: append([]error{end}, is...)}
}

type cause struct {
	text   string
	unwrap []error
}

func (c *cause) Error() string   { return c.text }
func (c *cause) Unwrap() []error { return c.unwrap }

func GoneOf(readErr error) policyline.Gone {
	if errors.Is(readErr, syscall.ETIMEDOUT) {
		return policyline.Vanished
	}
	return policyline.HungUp
}

func AnswerWithin(ctx context.Context, limit time.Duration, end policyline.End) (_ context.Context, answered func(), done context.CancelCauseFunc) {
	ctx, cancel := context.WithCancelCause(ctx)
	var mu sync.Mutex
	var timer *time.Timer
	stopped := false
	stop := func() {
		mu.Lock()
		defer mu.Unlock()
		stopped = true
		if timer != nil {
			timer.Stop()
		}
	}
	trace := &httptrace.ClientTrace{WroteRequest: func(httptrace.WroteRequestInfo) {
		mu.Lock()
		defer mu.Unlock()
		if !stopped && timer == nil {
			timer = time.AfterFunc(limit, func() { cancel(end) })
		}
	}}
	return httptrace.WithClientTrace(ctx, trace), stop, func(err error) { stop(); cancel(err) }
}

type Upload struct {
	rc   *http.ResponseController
	body io.Reader

	mu       sync.Mutex
	limit    time.Duration
	deadline time.Time
}

func NewUpload(w http.ResponseWriter, body io.Reader, limit time.Duration) (*Upload, error) {
	rc := http.NewResponseController(w)
	if err := rc.SetReadDeadline(time.Time{}); err != nil {
		return nil, err
	}
	return &Upload{rc: rc, body: body, limit: limit}, nil
}

func (u *Upload) Lower(app time.Duration) {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.limit = policyline.Lower(app, u.limit)
}

func (u *Upload) Limit() time.Duration {
	u.mu.Lock()
	defer u.mu.Unlock()
	return u.limit
}

func (u *Upload) Waits() {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.deadline = time.Now().Add(u.limit)
	_ = u.rc.SetReadDeadline(u.deadline)
}

func (u *Upload) Moved() {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.deadline = time.Time{}
	_ = u.rc.SetReadDeadline(time.Time{})
}

func (u *Upload) Expired() bool {
	u.mu.Lock()
	defer u.mu.Unlock()
	return !u.deadline.IsZero() && !time.Now().Before(u.deadline)
}

func (u *Upload) Read(p []byte) (int, error) {
	n, err := u.body.Read(p)
	if errors.Is(err, os.ErrDeadlineExceeded) && u.Expired() {
		return n, policyline.OwnLimit{Whose: policyline.SilentUpload}
	}
	if err != nil {
		u.Moved()
	}
	return n, err
}

type Demanded interface {
	Waits()
	Moved()
}

type Demand struct {
	mu   sync.Mutex
	sent uint64
	to   Demanded
}

func DemandOf(from io.Reader) *Demand {
	to, ok := from.(Demanded)
	if !ok {
		return nil
	}
	return &Demand{to: to}
}

func (d *Demand) ReaderWaits(at uint64) {
	if d == nil {
		return
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if at == d.sent {
		d.to.Waits()
	}
}

func (d *Demand) Sending(n int) {
	if d == nil {
		return
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	d.sent += uint64(n)
	d.to.Moved()
}
