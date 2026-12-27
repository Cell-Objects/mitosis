package transport

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"maps"
	"math"
	"net"
	"net/http"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/peerauth"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/place"
	"github.com/Cell-Objects/mitosis-go/go/internal/line"
	policyline "github.com/Cell-Objects/mitosis-go/go/internal/policy/line"
	"github.com/Cell-Objects/mitosis-go/go/internal/trace"
)

const (
	defaultPostTimeout   = 10 * time.Second
	streamConnectTimeout = 5 * time.Second

	versionHeader = "X-Cells-Peer-Version"
	versionText   = "5"
)

type Signer interface {
	SignedHeaders(method, pathAndQuery string, body []byte, target string) (http.Header, error)
	SignNames(signed http.Header, target place.Names) error
	ReadAnswer(request http.Header, method, pathAndQuery string, response *http.Response, limit int64) (peerauth.Answer, error)
	ReadHead(request http.Header, method, pathAndQuery string, response *http.Response) peerauth.Answer
}

type Target struct {
	Node, Addr string
	Place      place.ID
}

func answerLimit(path string, status int) int64 {
	if path == TailPath && status == http.StatusOK {
		return math.MaxInt64 - 1
	}
	return MaxControlBody
}

type Client struct {
	signer    Signer
	authorize func(http.Header) error
	posts     *http.Client
	fresh     *http.Client
	carrier   http.RoundTripper
	idle      []interface{ CloseIdleConnections() }
	lines     policyline.Peer
}

func NewClient(signer Signer, authorize func(http.Header) error, carrier http.RoundTripper) *Client {
	return NewClientOn(signer, authorize, carrier, policyline.Defaults().Peer)
}

func NewClientOn(signer Signer, authorize func(http.Header) error, carrier http.RoundTripper, lines policyline.Peer) *Client {
	c := &Client{signer: signer, authorize: authorize, lines: lines}
	if carrier != nil {
		fresh := carrier
		if kept, ok := carrier.(*http.Transport); ok {
			fresh = unkept(kept)
		}
		c.posts, c.fresh = noRedirects(carrier), noRedirects(fresh)
		c.carrier = c.posts.Transport
		return c
	}
	posts := line.Transport(90 * time.Second)
	posts.DisableCompression, posts.MaxIdleConnsPerHost = true, math.MaxInt
	posts.DialContext = line.Dialer(lines.Reach, lines.Probes(), nil).DialContext
	c.posts, c.fresh = noRedirects(posts), noRedirects(unkept(posts))
	c.idle = append(c.idle, posts)
	return c
}

func noRedirects(carrier http.RoundTripper) *http.Client {
	return &http.Client{
		Transport:     trace.Transport(trace.NodeLog, "nodelog.client", carrier),
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
}

func unkept(t *http.Transport) *http.Transport {
	t = t.Clone()
	t.DisableKeepAlives = true
	return t
}

func (c *Client) Close() {
	for _, transport := range c.idle {
		transport.CloseIdleConnections()
	}
}

func (c *Client) request(ctx context.Context, to Target, path string, body []byte) (*http.Request, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+to.Addr+path, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	signed, err := c.signer.SignedHeaders(http.MethodPost, path, body, to.Node)
	if err != nil {
		return nil, err
	}
	if err := c.signer.SignNames(signed, place.Names{Place: to.Place}); err != nil {
		return nil, err
	}
	request.Header.Set("Accept", "*/*")
	request.Header.Set("User-Agent", "")
	maps.Copy(request.Header, signed)
	if c.authorize != nil {
		if err := c.authorize(request.Header); err != nil {
			return nil, err
		}
	}
	return request, nil
}

func (c *Client) Post(ctx context.Context, to Target, path string, body []byte, timeout time.Duration) ([]byte, error) {
	if timeout == 0 {
		timeout = defaultPostTimeout
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	request, err := c.request(ctx, to, path, body)
	if err != nil {
		return nil, err
	}
	client := c.posts
	if ctx.Value(onNewConnection{}) != nil {
		client = c.fresh
	}
	response, err := client.Do(request)
	if err != nil {
		return nil, err
	}
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode < 200 || response.StatusCode > 299 {
		detail := fmt.Sprintf("peer %s answered %s", to.Node, statusText(response.StatusCode))
		return nil, c.refusal(request, path, response, detail, cancel)
	}
	if err := validateResponse(response.Header); err != nil {
		return nil, &AnsweredError{Err: err}
	}
	answer, err := c.signer.ReadAnswer(request.Header, request.Method, path, response, answerLimit(path, response.StatusCode))
	if err != nil {
		return nil, &AnsweredError{Err: err}
	}
	served, ok := answer.(peerauth.Served)
	if !ok {
		return nil, unsigned(to)
	}
	return served.Body, nil
}

func (c *Client) refusal(request *http.Request, path string, response *http.Response, detail string, cut func()) *StatusError {
	stalled := time.AfterFunc(peerauth.ExcerptWait, cut)
	defer stalled.Stop()
	by, _ := c.signer.ReadAnswer(request.Header, request.Method, path, response, answerLimit(path, response.StatusCode))
	return &StatusError{Status: response.StatusCode, Detail: detail, Answer: peerauth.Words(by), By: by,
		Foreign: len(response.Header.Values(versionHeader)) == 0}
}

func (c *Client) OpenStream(ctx context.Context, to Target, path string) (io.ReadWriteCloser, error) {
	life, end := context.WithCancel(context.WithoutCancel(ctx))
	request, err := c.request(life, to, path, nil)
	if err != nil {
		end()
		return nil, err
	}
	out, in := io.Pipe()
	request.Body, request.GetBody, request.ContentLength = out, nil, -1
	stream := &clientStream{in: in, end: end, lines: c.lines}
	context.AfterFunc(life, func() { in.CloseWithError(context.Cause(life)) })
	fail := func(err error) (io.ReadWriteCloser, error) {
		_ = stream.Close()
		return nil, err
	}
	carrier := c.carrier
	if carrier == nil {
		carrier = trace.Transport(trace.NodeLog, "nodelog.client", stream.connection())
	}
	handshake := context.AfterFunc(ctx, end)
	response, err := carrier.RoundTrip(request)
	if !handshake() {
		if err == nil {
			_ = response.Body.Close()
		}
		return fail(context.Cause(ctx))
	}
	if err != nil {
		return fail(err)
	}
	stream.body = response.Body
	if response.StatusCode != http.StatusOK {
		detail := fmt.Sprintf("peer %s refused the stream: %s", to.Node, statusText(response.StatusCode))
		refused := c.refusal(request, path, response, detail, end)
		_ = response.Body.Close()
		return fail(refused)
	}
	if err := validateResponse(response.Header); err != nil {
		return fail(err)
	}
	if _, ok := c.signer.ReadHead(request.Header, request.Method, path, response).(peerauth.Served); !ok {
		return fail(unsigned(to))
	}
	return stream, nil
}

type clientStream struct {
	in    *io.PipeWriter
	body  io.ReadCloser
	end   context.CancelFunc
	lines policyline.Peer
}

func (s *clientStream) connection() http.RoundTripper {
	dialer := line.Dialer(streamConnectTimeout, s.lines.Probes(), nil)
	transport := line.Transport(0)
	transport.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
		conn, err := dialer.DialContext(ctx, network, addr)
		if err != nil {
			return nil, err
		}
		return &mortal{Conn: conn, died: func(err error) { s.in.CloseWithError(err) }}, nil
	}
	transport.DisableCompression, transport.DisableKeepAlives = true, true
	return transport
}

type mortal struct {
	net.Conn
	died func(error)
}

func (m *mortal) Read(p []byte) (int, error) {
	n, err := m.Conn.Read(p)
	if err != nil {
		m.died(err)
	}
	return n, err
}

func (s *clientStream) Read(p []byte) (int, error) {
	n, err := s.body.Read(p)
	if err != nil {
		s.in.CloseWithError(net.ErrClosed)
	}
	return n, err
}

func (s *clientStream) Write(p []byte) (int, error) { return s.in.Write(p) }

func (s *clientStream) Close() error {
	_ = s.in.Close()
	if s.body != nil {
		_ = s.body.Close()
	}
	s.end()
	return nil
}

func validateResponse(headers http.Header) error {
	versions := headers.Values(versionHeader)
	if len(versions) == 0 {
		return &VersionError{Foreign: true}
	}
	if versions[0] != versionText {
		return &VersionError{Version: versions[0]}
	}
	return nil
}
