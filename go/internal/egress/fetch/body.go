package fetch

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/url"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/egress/stream"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
)

type ResponseBody struct {
	ex        *exchange
	r         io.ReadCloser
	truncated func() bool
	trace     context.Context
	read      atomic.Int64
	told      atomic.Bool

	mu   sync.Mutex
	over error
}

func (b *ResponseBody) Read(p []byte) (int, error) {
	if err := b.result(nil); err != nil {
		return 0, err
	}
	if len(p) == 0 {
		return 0, nil
	}
	n, err := b.r.Read(p)
	b.read.Add(int64(n))
	if err == nil {
		return n, nil
	}
	if outcome.Ended(err) && b.truncated != nil && b.truncated() {
		err = ErrTruncated
	}
	if outcome.Ended(err) {
		if outcome.Ended(b.result(io.EOF)) {
			b.ex.finish()
			_ = b.r.Close()
			b.ex.rests()
			b.traceEnd("eof", nil)
		}
		return n, b.result(nil)
	}
	err = b.ex.cause(err)
	b.ex.fail(err)
	_ = b.r.Close()
	b.traceEnd("failed", err)
	return n, b.result(&Error{Kind: BodyFailed, Err: err})
}

func (b *ResponseBody) result(end error) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.over == nil {
		b.over = end
	}
	return b.over
}

func (b *ResponseBody) Cancel(cause error) {
	if !outcome.Ended(b.result(&Error{Kind: BodyFailed, Err: cause})) {
		b.traceEnd("cancelled", cause)
		b.ex.fail(cause)
		_ = b.r.Close()
	}
}

func (b *ResponseBody) Close() error {
	b.Cancel(stream.ErrFinished)
	return nil
}

const (
	redirectBody  = 2 << 10
	redirectGrace = 50 * time.Millisecond
)

var errRedirectBody = errors.New("the body of a followed redirect is not wanted")

func (b *ResponseBody) drain(response *http.Response) {
	if response.ProtoMajor != 1 || response.Close || response.ContentLength > redirectBody {
		return
	}
	late := time.AfterFunc(redirectGrace, func() { b.Cancel(errRedirectBody) })
	defer late.Stop()
	_, _ = io.CopyN(io.Discard, b, redirectBody+1)
}

func failed(asked *url.URL, err error) error {
	var known *Error
	if errors.As(err, &known) {
		return err
	}
	return &Error{Kind: Failed, URL: asked, Err: err}
}
