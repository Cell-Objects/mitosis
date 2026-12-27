package transport

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"sync"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/peerauth"
	"github.com/Cell-Objects/mitosis-go/go/internal/logtier"
)

const (
	RoutePrefix = "/peer/log/"
	AppendPath  = RoutePrefix + "append"
	SealPath    = RoutePrefix + "seal"
	TailPath    = RoutePrefix + "tail"
	StreamPath  = RoutePrefix + "stream"

	streamProtocol = "cellobjects-log-stream"
)

type Transport interface {
	Post(ctx context.Context, to Target, path string, body []byte, timeout time.Duration) ([]byte, error)
	OpenStream(ctx context.Context, to Target, path string) (io.ReadWriteCloser, error)
}

type onNewConnection struct{}

func OnNewConnection(ctx context.Context) context.Context {
	return context.WithValue(ctx, onNewConnection{}, true)
}

type StatusError struct {
	Status  int
	Detail  string
	Answer  string
	Foreign bool
	By      peerauth.Answer
}

func NotMe(err error) (by peerauth.NotMe, ok bool) {
	var status *StatusError
	if errors.As(err, &status) {
		by, ok = status.By.(peerauth.NotMe)
	}
	return by, ok
}

func (e *StatusError) Error() string {
	return fmt.Sprintf("%s: peer answered %s", e.Detail, statusText(e.Status))
}

type AnsweredError struct {
	Err error
}

func (e *AnsweredError) Error() string { return e.Err.Error() }
func (e *AnsweredError) Unwrap() error { return e.Err }

var ErrUnsigned = errors.New("the answer is not signed by the node that was asked")

func unsigned(to Target) error {
	return &AnsweredError{Err: fmt.Errorf("%w: %s at %s", ErrUnsigned, to.Node, to.Addr)}
}

type VersionError struct {
	Version string
	Foreign bool
}

func (e *VersionError) Error() string {
	if e.Foreign {
		return "peer response has no protocol version"
	}
	return fmt.Sprintf("peer responded with incompatible protocol version %q", e.Version)
}

func Answered(err error) bool {
	var status *StatusError
	var answered *AnsweredError
	return errors.As(err, &status) || errors.As(err, &answered)
}

func statusText(status int) string {
	text := http.StatusText(status)
	if text == "" {
		text = "<unknown status code>"
	}
	return fmt.Sprintf("%d %s", status, text)
}

func incapable(err error) bool {
	if errors.Is(err, ErrUnsigned) {
		return true
	}
	var status *StatusError
	if !errors.As(err, &status) {
		return false
	}
	switch status.Status {
	case http.StatusNotFound, http.StatusMethodNotAllowed, http.StatusNotImplemented:
		return true
	}
	return false
}

type Clock interface {
	Now() time.Duration
	NewTimer(d time.Duration) (fired <-chan time.Time, stop func() bool)
}

type systemClock struct{ origin time.Time }

func NewClock() Clock { return systemClock{origin: time.Now()} }

func (c systemClock) Now() time.Duration { return time.Since(c.origin) }

func (c systemClock) NewTimer(d time.Duration) (<-chan time.Time, func() bool) {
	timer := time.NewTimer(d)
	return timer.C, timer.Stop
}

func nowMs(c Clock) uint64 { return uint64(c.Now() / time.Millisecond) }

func millis(ms uint64) time.Duration {
	return time.Duration(min(ms, uint64(math.MaxInt64/time.Millisecond))) * time.Millisecond
}

func sinceMs(now, started uint64) uint64 { return now - min(now, started) }

type Health struct {
	mu     sync.Mutex
	ledger logtier.FollowerHealth
}

func (h *Health) With(f func(*logtier.FollowerHealth)) {
	h.mu.Lock()
	defer h.mu.Unlock()
	f(&h.ledger)
}
