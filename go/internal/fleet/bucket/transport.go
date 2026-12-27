package bucket

import (
	"bytes"
	"context"
	"crypto/tls"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/alarm/fleetclock"
	"github.com/Cell-Objects/mitosis-go/go/internal/line"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/httpstatus"
	policyline "github.com/Cell-Objects/mitosis-go/go/internal/policy/line"
)

type lane int

const (
	laneBounded lane = iota
	laneCAS
	laneStream
	laneUpload

	laneCount
)

func newHTTPClient(t Timeouts, l lane, noProxy bool) *http.Client {
	return newClient(t, l, clientOptions{noProxy: noProxy})
}

type DialFunc func(ctx context.Context, network, address string) (net.Conn, error)

type clientOptions struct {
	noProxy bool
	dial    DialFunc `optional:"a plain connection: the node's own buckets go wherever the operator says"`
	remote  bool
}

func newClient(t Timeouts, l lane, o clientOptions) *http.Client {
	dial := o.dial
	moving := l == laneUpload || o.remote && l != laneStream
	var control line.Control
	if moving {
		control = func(_ context.Context, _, _ string, raw syscall.RawConn) error {
			line.LimitUnsent(raw)
			return nil
		}
	}
	dialContext := line.Dialer(t.Connect, t.Probes, control).DialContext
	if dial != nil {
		dialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
			ctx, cancel := context.WithTimeout(ctx, t.Connect)
			defer cancel()
			return dial(ctx, network, address)
		}
	}
	transport := line.Transport(90 * time.Second)
	transport.Proxy = http.ProxyFromEnvironment
	transport.DialContext, transport.TLSHandshakeTimeout = dialContext, t.Connect
	transport.TLSClientConfig = &tls.Config{Time: fleetclock.Now}
	transport.MaxIdleConns, transport.MaxIdleConnsPerHost = 256, 128
	transport.MaxResponseHeaderBytes = line.MaxAnswerHead
	transport.ExpectContinueTimeout = time.Second
	transport.DisableCompression = true
	protocols := new(http.Protocols)
	protocols.SetHTTP1(true)
	transport.Protocols = protocols

	if o.noProxy {
		transport.Proxy = nil
	}

	client := &http.Client{Transport: transport}
	if l == laneCAS {
		client.Transport = retireRejected{transport}
	}
	switch {
	case l == laneStream:
		client.Transport = checkedRange{Transport: transport, stall: t.Stall}
	case l == laneUpload:
		client.Transport = movingUpload{Transport: transport, stall: t.Stall}
	case o.remote:
		client.Transport = movingUpload{Transport: transport, stall: t.Stall, next: client.Transport}
	default:
		client.Timeout = t.Request
	}
	client.CheckRedirect = func(req *http.Request, via []*http.Request) error {
		if o.remote || l == laneCAS || len(via) >= 10 || req.Response == nil {
			return http.ErrUseLastResponse
		}
		switch req.Response.StatusCode {
		case http.StatusTemporaryRedirect, http.StatusPermanentRedirect:
			return nil
		}
		return http.ErrUseLastResponse
	}
	return client
}

type checkedRange struct {
	*http.Transport
	stall time.Duration
}

func (t checkedRange) RoundTrip(req *http.Request) (*http.Response, error) {
	ctx, answered, done := line.AnswerWithin(req.Context(), t.stall, policyline.OwnLimit{Whose: policyline.Store})
	resp, err := t.Transport.RoundTrip(req.WithContext(ctx))
	answered()
	if err != nil {
		stalled := line.Of(ctx, nil) == policyline.End(policyline.OwnLimit{Whose: policyline.Store})
		done(nil)
		if stalled {
			return resp, &headersStalled{t.stall}
		}
		return resp, err
	}
	resp.Body = &closingBody{ReadCloser: resp.Body, close: func() { done(nil) }}
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return resp, nil
	}
	header := req.Header.Get("Range")
	if header == "" {
		header = req.Header.Get("x-ms-range")
	}
	first, _, _ := strings.Cut(strings.TrimPrefix(header, "bytes="), "-")
	from, err := strconv.ParseUint(first, 10, 64)
	if err != nil || from == 0 {
		return resp, nil
	}
	start, _, _, err := parseContentRange(resp.Header.Get("Content-Range"))
	if resp.StatusCode == http.StatusPartialContent && err == nil && start == from {
		return resp, nil
	}
	_ = resp.Body.Close()
	sent := resp.Header.Get("Content-Range")
	if sent == "" {
		sent = "(no Content-Range)"
	}
	return nil, &Error{Kind: KindInvalidRange, Op: "get", Err: fmt.Errorf("asked for bytes from %d, got %s %s",
		from, httpstatus.Display(resp.StatusCode), sent)}
}

type retireRejected struct{ *http.Transport }

func (t retireRejected) RoundTrip(req *http.Request) (*http.Response, error) {
	const suffix = "</Error"
	ctx, retire := context.WithCancel(req.Context())
	resp, err := t.Transport.RoundTrip(req.WithContext(ctx))
	if err != nil {
		retire()
		return resp, err
	}
	answer := &cancelBody{resp.Body, retire}
	resp.Body = answer
	if resp.StatusCode < 400 || resp.ContentLength <= int64(len(suffix)) || resp.ContentLength > 1<<20 {
		return resp, nil
	}
	body := make([]byte, resp.ContentLength-1, resp.ContentLength)
	n, err := io.ReadFull(answer, body)
	switch {
	case err != nil:
		resp.Body = prefixedBody{io.MultiReader(bytes.NewReader(body[:n]), failedReader{err}), answer}
	case bytes.HasSuffix(body, []byte(suffix)):
		retire()
		resp.Body = io.NopCloser(bytes.NewReader(append(body, '>')))
	default:
		resp.Body = prefixedBody{io.MultiReader(bytes.NewReader(body), answer), answer}
	}
	return resp, nil
}

type prefixedBody struct {
	io.Reader
	io.Closer
}

type failedReader struct{ err error }

func (r failedReader) Read([]byte) (int, error) { return 0, r.err }

type cancelBody struct {
	io.ReadCloser
	cancel context.CancelFunc
}

func (b *cancelBody) Close() error {
	err := b.ReadCloser.Close()
	b.cancel()
	return err
}

func notSent(ctx context.Context, op, key string) error {
	if err := ctx.Err(); err != nil {
		return &Error{Kind: KindNotSent, Op: op, Key: key, Err: err}
	}
	return nil
}

type headersStalled struct{ stall time.Duration }

func (e *headersStalled) Error() string {
	return fmt.Sprintf("no response headers for %d s", int64(e.stall/time.Second))
}
func (e *headersStalled) Timeout() bool   { return true }
func (e *headersStalled) Temporary() bool { return true }

type closingBody struct {
	io.ReadCloser
	once  sync.Once
	close func()
}

func (c *closingBody) Close() error {
	err := c.ReadCloser.Close()
	c.once.Do(c.close)
	return err
}
