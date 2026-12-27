package peertunnel

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptrace"
	nettextproto "net/textproto"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/peerauth"
	"github.com/Cell-Objects/mitosis-go/go/internal/line"
	policyline "github.com/Cell-Objects/mitosis-go/go/internal/policy/line"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/parts"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/routing"
)

type Peer struct {
	Node string
	Addr string
}

type Signer interface {
	SignedHeaders(method, pathAndQuery string, body []byte, target string) (http.Header, error)
}

type Options struct {
	Signer     Signer                                                            `required:"signs a call for the node it is meant for"`
	Authorize  func(http.Header) (sent bool)                                     `required:"adds the operator token, when the fleet has one"`
	Refusal    func(status int, header http.Header, sent bool) string            `required:"says in words why another node refused the operator token"`
	Dial       func(ctx context.Context, network, addr string) (net.Conn, error) `optional:"a plain TCP connection"`
	IdleExpiry time.Duration
	Lines      policyline.Peer
}

type Client struct {
	options Options
	conns   *conns
	ctx     context.Context
	cancel  context.CancelCauseFunc
}

var errClosed = errors.New("the peer client is closed")

func NewClient(options Options) *Client {
	parts.Must(options)
	if options.Lines == (policyline.Peer{}) {
		options.Lines = policyline.Defaults().Peer
	}
	if options.Dial == nil {
		options.Dial = line.Dialer(options.Lines.Reach, options.Lines.Probes(), nil).DialContext
	}
	if options.IdleExpiry == 0 {
		options.IdleExpiry = options.Lines.ClientIdle()
	}
	protocols := new(http.Protocols)
	protocols.SetUnencryptedHTTP2(true)
	c := &Client{options: options}
	transport := line.Transport(0)
	transport.Proxy, transport.DialContext, transport.Protocols = nil, options.Dial, protocols
	transport.HTTP2, transport.DisableCompression = HTTP2(options.Lines), true
	c.conns = &conns{expiry: options.IdleExpiry, peers: map[string]*peerConns{}, transport: transport}
	c.ctx, c.cancel = context.WithCancelCause(context.Background())
	return c
}

func (c *Client) Close() {
	c.cancel(errClosed)
	c.conns.close()
}

type CallError struct {
	Attempt   routing.Attempt
	BodyTaken bool
	Err       error
}

func (e *CallError) Error() string { return e.Err.Error() }

func (e *CallError) Unwrap() error { return e.Err }

type SourceError struct{ Err error }

func (e *SourceError) Error() string { return "the request body failed: " + e.Err.Error() }

func (e *SourceError) Unwrap() error { return e.Err }

var ErrStaleRoute = errors.New("peer rejected the stale route")

func (c *Client) Fetch(ctx context.Context, peer Peer, call *Fetch) (answer *Answer, bodyTaken bool, err error) {
	header := http.Header{}
	appHeader(header, call.Header)
	header.Set(scopeHeader, call.Scope)
	header.Set(methodHeader, call.Method)
	target, _, _ := strings.Cut(call.URL, "#")
	header.Set(urlHeader, target)
	if call.Name != "" {
		header.Set(nameHeader, call.Name)
	}
	if call.RequestID != (RequestID{}) {
		header.Set(requestIDHeader, call.RequestID.String())
	}
	if call.CapacityHandoff {
		header.Set(handoffHeader, "1")
	}
	if call.Visitor != "" {
		header.Set(visitorHeader, call.Visitor)
	}
	return c.call(ctx, peer, fetchPath, header, call.Body, asksForWebSocket(call.Header))
}

func (c *Client) RPC(ctx context.Context, peer Peer, call *RPC) (answer *Answer, argsTaken bool, err error) {
	contentType := "application/octet-stream"
	if call.JSON {
		contentType = "application/json"
	}
	header := http.Header{"Content-Type": {contentType}}
	header.Set(scopeHeader, call.Scope)
	header.Set(rpcMethodHeader, call.Method)
	if call.Name != "" {
		header.Set(nameHeader, call.Name)
	}
	if call.Visitor != "" {
		header.Set(visitorHeader, call.Visitor)
	}
	body := Body{Bytes: call.Args}
	if call.ArgsStream != nil {
		body = Body{Stream: call.ArgsStream, Length: call.ArgsLength}
	}
	return c.call(ctx, peer, rpcPath, header, body, false)
}

func asksForWebSocket(header http.Header) bool {
	for name, values := range header {
		if strings.EqualFold(name, "Upgrade") {
			for _, value := range values {
				if strings.EqualFold(strings.TrimSpace(value), "websocket") {
					return true
				}
			}
		}
	}
	return false
}

func (c *Client) call(ctx context.Context, peer Peer, path string, header http.Header, body Body, duplex bool) (*Answer, bool, error) {
	if duplex {
		body.close()
		body = Body{}
	}
	ctx, cancel := context.WithCancelCause(ctx)
	stop := context.AfterFunc(c.ctx, func() { cancel(errClosed) })
	end := func() { stop(); cancel(nil) }

	var refusedOn *http.ClientConn
	for retried := false; ; retried = true {
		try, err := c.prepare(ctx, peer, path, header, body, duplex)
		if err != nil {
			end()
			return nil, false, &CallError{Attempt: routing.AttemptNeverConnected, Err: err}
		}
		response, conn, err := c.conns.roundTrip(try.request, refusedOn)
		if err == nil {
			return c.answer(ctx, peer, try, response, end)
		}
		attempt := attemptOf(err)
		switch {
		case ctx.Err() != nil:
			err = context.Cause(ctx)
			attempt = attemptOf(err)
		case conn != nil && unprocessed(err):
			if keptBack := try.upload.refuse(); !retried && keptBack {
				try.close()
				refusedOn = conn
				continue
			}
			attempt = routing.AttemptNeverConnected
		}
		taken := try.upload.taken()
		try.close()
		end()
		return nil, taken, &CallError{Attempt: attempt, BodyTaken: taken, Err: fmt.Errorf("call peer %s: %w", peer.Addr, err)}
	}
}

type try struct {
	request   *http.Request
	sentToken bool
	upload    *heldBody
	toOwner   *io.PipeWriter
}

func (t *try) close() {
	if t.toOwner != nil {
		_ = t.toOwner.Close()
	}
}

func (c *Client) prepare(ctx context.Context, peer Peer, path string, header http.Header, body Body, duplex bool) (*try, error) {
	header = header.Clone()
	signed, err := c.options.Signer.SignedHeaders(http.MethodPost, path, nil, peer.Node)
	if err != nil {
		return nil, err
	}
	for name, values := range signed {
		header[name] = values
	}
	header.Set(peerauth.ResponseVersionHeader, fmt.Sprint(peerauth.ProtocolVersion))
	sentToken := false
	if c.options.Authorize != nil {
		sentToken = c.options.Authorize(header)
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+peer.Addr+path, nil)
	if err != nil {
		return nil, err
	}
	request.Header = header
	t := &try{request: request, sentToken: sentToken}
	switch {
	case duplex:
		var fromClient *io.PipeReader
		fromClient, t.toOwner = io.Pipe()
		t.request.Body, t.request.ContentLength = fromClient, -1
	case body.Stream != nil:
		upload := &heldBody{source: body.Stream, release: make(chan struct{}), ctx: ctx}
		t.upload = upload
		t.request.Body, t.request.ContentLength = upload, body.Length
		t.request = t.request.WithContext(httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{
			Got1xxResponse: func(code int, _ nettextproto.MIMEHeader) error {
				if code == http.StatusContinue {
					upload.start()
				}
				return nil
			},
		}))
	default:
		t.request.ContentLength = int64(len(body.Bytes))
		t.request.GetBody = func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(body.Bytes)), nil }
		t.request.Body, _ = t.request.GetBody()
	}
	return t, nil
}

func (c *Client) answer(ctx context.Context, peer Peer, t *try, response *http.Response, end func()) (*Answer, bool, error) {
	upload := t.upload
	if err := c.check(response, t.sentToken); err != nil {
		upload.refuse()
		_ = response.Body.Close()
		if ctx.Err() != nil {
			err = context.Cause(ctx)
		}
		taken := upload.taken()
		t.close()
		end()
		return nil, taken, &CallError{Attempt: attemptOf(err), BodyTaken: taken, Err: fmt.Errorf("call peer %s: %w", peer.Addr, err)}
	}
	status, _ := strconv.Atoi(response.Header.Get(statusHeader))
	answer := &Answer{Status: status, Header: fromAppHeader(response.Header)}
	stream := &answerBody{body: response.Body, ctx: ctx, end: end, upload: upload}
	switch {
	case status == http.StatusSwitchingProtocols && t.toOwner != nil:
		answer.Upgraded = &callerStream{answerBody: stream, toOwner: t.toOwner, peer: peer.Addr}
		return answer, false, nil
	case answer.Stale():
		text, _ := io.ReadAll(io.LimitReader(response.Body, 64<<10))
		untouched := upload.refuse()
		stream.finish()
		t.close()
		answer.Body = Body{Bytes: text}
		return answer, !untouched, nil
	default:
		upload.start()
	}
	t.close()
	answer.Body = Body{Stream: stream, Length: response.ContentLength}
	return answer, upload.taken(), nil
}

func (c *Client) check(response *http.Response, sentToken bool) error {
	if err := peerauth.ValidateResponse(response.Header); err != nil {
		return err
	}
	if response.Header.Get(statusHeader) != "" && response.StatusCode == http.StatusOK {
		return nil
	}
	if c.options.Refusal != nil {
		if reason := c.options.Refusal(response.StatusCode, response.Header, sentToken); reason != "" {
			return fmt.Errorf("answered %d: %s", response.StatusCode, reason)
		}
	}
	if response.Header.Get(StaleRouteHeader) == StaleRouteValue {
		return ErrStaleRoute
	}
	text, _ := io.ReadAll(io.LimitReader(response.Body, 1<<10))
	return fmt.Errorf("answered %d: %s", response.StatusCode, strings.ToValidUTF8(string(text), "?"))
}

func attemptOf(err error) routing.Attempt {
	var dial *net.OpError
	switch {
	case errors.Is(err, ErrStaleRoute):
		return routing.AttemptNotOwner
	case errors.As(err, &dial) && dial.Op == "dial":
		return routing.AttemptNeverConnected
	}
	return routing.AttemptAmbiguous
}

func unprocessed(err error) bool {
	var reset streamReset
	if errors.As(err, &reset) {
		return reset.Code == refusedStream
	}
	text := err.Error()
	return text == "http2: client conn not usable" ||
		text == "http2: client conn could not be established" ||
		text == "http2: Transport received Server's graceful shutdown GOAWAY" ||
		strings.HasPrefix(text, "http2: Transport received GOAWAY from server ErrCode:")
}

type streamReset struct {
	StreamID uint32
	Code     uint32
	Cause    error
}

func (e streamReset) Error() string {
	return fmt.Sprintf("stream %d reset with code %d", e.StreamID, e.Code)
}

const refusedStream = 0x7

type heldBody struct {
	source  io.ReadCloser
	ctx     context.Context
	release chan struct{}

	mu       sync.Mutex
	released bool
	state    heldState
}

type heldState uint8

const (
	heldUndecided heldState = iota
	heldStarted
	heldRefused
	heldDropped
)

func (b *heldBody) set(state heldState) {
	b.state = state
	if !b.released {
		b.released = true
		close(b.release)
	}
}

func (b *heldBody) start() {
	if b == nil {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	switch b.state {
	case heldUndecided:
		b.set(heldStarted)
	case heldDropped:
		b.set(heldStarted)
		_ = b.source.Close()
	case heldStarted, heldRefused:
	}
}

func (b *heldBody) refuse() bool {
	if b == nil {
		return true
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.state == heldUndecided || b.state == heldDropped {
		b.set(heldRefused)
	}
	return b.state == heldRefused
}

func (b *heldBody) taken() bool {
	if b == nil {
		return false
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.state == heldStarted
}

var errRefused = errors.New("the owner refused the call")

func (b *heldBody) Read(p []byte) (int, error) {
	select {
	case <-b.release:
	case <-b.ctx.Done():
		return 0, context.Cause(b.ctx)
	}
	if !b.taken() {
		return 0, errRefused
	}
	n, err := b.source.Read(p)
	if err != nil && !outcome.Ended(err) {
		err = &SourceError{Err: err}
	}
	return n, err
}

func (b *heldBody) Close() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	switch b.state {
	case heldUndecided:
		b.set(heldDropped)
	case heldStarted:
		return b.source.Close()
	case heldRefused, heldDropped:
	}
	return nil
}

type answerBody struct {
	body   io.ReadCloser
	ctx    context.Context
	end    func()
	upload *heldBody
	once   sync.Once
}

func (b *answerBody) Read(p []byte) (int, error) {
	n, err := b.body.Read(p)
	switch {
	case err == nil:
	case outcome.Ended(err):
		b.finish()
	case b.ctx.Err() != nil:
		err = context.Cause(b.ctx)
		if err == nil || errors.Is(err, context.Canceled) {
			err = errors.New("the answer was closed")
		}
	}
	return n, err
}

func (b *answerBody) finish() {
	b.once.Do(func() {
		_ = b.body.Close()
		b.end()
	})
}

func (b *answerBody) Close() error {
	b.finish()
	return nil
}

type callerStream struct {
	*answerBody
	toOwner *io.PipeWriter
	peer    string
}

func (s *callerStream) Write(p []byte) (int, error) { return s.toOwner.Write(p) }

func (s *callerStream) Close() error {
	_ = s.toOwner.Close()
	return s.answerBody.Close()
}

type streamAddr string

func (a streamAddr) Network() string { return "cellobjects" }
func (a streamAddr) String() string  { return string(a) }

func (s *callerStream) LocalAddr() net.Addr  { return streamAddr("caller") }
func (s *callerStream) RemoteAddr() net.Addr { return streamAddr(s.peer) }

func (s *callerStream) SetDeadline(time.Time) error      { return nil }
func (s *callerStream) SetWriteDeadline(time.Time) error { return nil }

func (s *callerStream) SetReadDeadline(t time.Time) error {
	if !t.IsZero() && time.Until(t) <= 0 {
		go func() { _ = s.Close() }()
	}
	return nil
}

func (c *Client) Transport() http.RoundTripper { return c.conns }
