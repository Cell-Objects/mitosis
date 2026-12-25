package bucket

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"sync/atomic"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
)

type movingUpload struct {
	*http.Transport
	stall time.Duration
	next  http.RoundTripper
}

type stallError struct{ stall time.Duration }

func (e *stallError) Error() string   { return fmt.Sprintf("the upload did not move for %s", e.stall) }
func (e *stallError) Timeout() bool   { return true }
func (e *stallError) Temporary() bool { return true }

func (t movingUpload) RoundTrip(req *http.Request) (*http.Response, error) {
	ctx, cancel := context.WithCancel(req.Context())
	w := &uploadWatch{stall: t.stall, cancel: cancel}
	w.timer = time.AfterFunc(t.stall, func() {
		w.stalled.Store(true)
		cancel()
	})
	watched := req.Clone(ctx)
	if req.Body != nil && req.Body != http.NoBody {
		watched.Body = &uploadBody{ReadCloser: req.Body, watch: w}
		if again := req.GetBody; again != nil {
			watched.GetBody = func() (io.ReadCloser, error) {
				body, err := again()
				if err != nil {
					return nil, err
				}
				return &uploadBody{ReadCloser: body, watch: w}, nil
			}
		}
	}
	next := http.RoundTripper(t.Transport)
	if t.next != nil {
		next = t.next
	}
	resp, err := next.RoundTrip(watched)
	if err != nil {
		w.stop()
		return nil, w.explain(err)
	}
	w.moved()
	resp.Body = &uploadAnswer{ReadCloser: resp.Body, watch: w}
	return resp, nil
}

type uploadWatch struct {
	stall   time.Duration
	timer   *time.Timer
	cancel  context.CancelFunc
	stalled atomic.Bool
}

func (w *uploadWatch) moved() { w.timer.Reset(w.stall) }

func (w *uploadWatch) stop() {
	w.timer.Stop()
	w.cancel()
}

func (w *uploadWatch) explain(err error) error {
	if err != nil && !outcome.Ended(err) && w.stalled.Load() {
		return &stallError{w.stall}
	}
	return err
}

type uploadBody struct {
	io.ReadCloser
	watch *uploadWatch
}

func (b *uploadBody) Read(p []byte) (int, error) {
	b.watch.moved()
	return b.ReadCloser.Read(p)
}

type uploadAnswer struct {
	io.ReadCloser
	watch *uploadWatch
}

func (b *uploadAnswer) Read(p []byte) (int, error) {
	b.watch.moved()
	n, err := b.ReadCloser.Read(p)
	return n, b.watch.explain(err)
}

func (b *uploadAnswer) Close() error {
	err := b.ReadCloser.Close()
	b.watch.stop()
	return err
}
