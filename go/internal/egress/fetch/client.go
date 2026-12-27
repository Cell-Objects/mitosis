package fetch

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/alarm/fleetclock"
	"github.com/Cell-Objects/mitosis-go/go/internal/egress/dial"
	"github.com/Cell-Objects/mitosis-go/go/internal/egress/stream"
	policyparts "github.com/Cell-Objects/mitosis-go/go/internal/policy/parts"
	"github.com/Cell-Objects/mitosis-go/go/internal/trace"

	"github.com/Cell-Objects/mitosis-go/go/internal/line"
	policyline "github.com/Cell-Objects/mitosis-go/go/internal/policy/line"
	"golang.org/x/net/http/httpguts"
)

type Config struct {
	Dialer           *dial.Dialer   `required:"opens every connection, under the policy of where fetch() may go"`
	Roots            *x509.CertPool `optional:"the system's certificate roots"`
	Timeout          time.Duration
	IdleTimeout      time.Duration
	LetGo            time.Duration
	Ping             time.Duration
	PingAnswer       time.Duration
	MaxIdlePerTenant int
	Sessions         int
	Proxy            ProxyEnv
}

type Client struct {
	config Config
	proxy  func(*url.URL) (*url.URL, error)
	ctx    context.Context
	cancel context.CancelCauseFunc

	mu      sync.Mutex
	closed  bool
	tenants map[string]*tenant
	conns   map[*originConn]struct{}
	freed   chan struct{}
	swept   time.Time
	wg      sync.WaitGroup
}

type tenant struct {
	name              string
	first, redirected *pool
	own               map[string]*pool
	sessions          tls.ClientSessionCache
	active            int
	used              time.Time
}

func New(config Config) (*Client, error) {
	if err := policyparts.Check(config); err != nil {
		return nil, err
	}
	if config.Roots == nil {
		config.Roots = dial.FetchRoots()
	}
	if config.Timeout <= 0 {
		config.Timeout = policyline.Defaults().Origin.Reach
	}
	if config.IdleTimeout <= 0 {
		config.IdleTimeout = policyline.Defaults().Origin.Idle
	}
	if config.PingAnswer <= 0 {
		config.PingAnswer = policyline.Defaults().Origin.PingAnswer
	}
	if config.LetGo <= 0 {
		config.LetGo = policyline.Defaults().Origin.LetGo
	}
	if config.MaxIdlePerTenant <= 0 {
		config.MaxIdlePerTenant = 64
	}
	if config.Sessions <= 0 {
		config.Sessions = policyline.Defaults().Origin.Sessions
	}
	c := &Client{
		config: config, tenants: make(map[string]*tenant), conns: make(map[*originConn]struct{}), freed: make(chan struct{}),
	}
	if config.Dialer.Policy().AllowsProxy() {
		c.proxy = config.Proxy.lookup()
	}
	c.ctx, c.cancel = context.WithCancelCause(context.Background())
	return c, nil
}

func (c *Client) Close() {
	c.mu.Lock()
	c.closed = true
	conns := c.conns
	c.conns = nil
	var pools []*pool
	for _, t := range c.tenants {
		pools = append(pools, t.pools()...)
	}
	c.tenants = nil
	c.mu.Unlock()
	c.cancel(ErrClosed)
	c.wg.Wait()
	for conn := range conns {
		_ = conn.Close()
	}
	closeIdle(pools)
}

func (c *Client) enter(name string) (*tenant, error) {
	var resting []*pool
	defer func() { closeIdle(resting) }()
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil, ErrClosed
	}
	now := time.Now()
	if now.Sub(c.swept) >= c.config.IdleTimeout {
		c.swept = now
		for name, t := range c.tenants {
			if t.active == 0 && now.Sub(t.used) >= 2*c.config.IdleTimeout {
				delete(c.tenants, name)
				resting = append(resting, t.pools()...)
			}
			c.forget(t, now.Add(-2*c.config.IdleTimeout))
		}
	}
	t := c.tenants[name]
	if t == nil {
		t = &tenant{name: name, own: make(map[string]*pool), sessions: smallSessions{tls.NewLRUClientSessionCache(c.config.Sessions)}}
		t.first, t.redirected = &pool{transport: c.transport(t)}, &pool{transport: c.transport(t)}
		c.tenants[name] = t
	}
	t.active++
	c.wg.Add(1)
	return t, nil
}

func (c *Client) leave(t *tenant) {
	c.mu.Lock()
	t.active--
	t.used = time.Now()
	c.mu.Unlock()
	c.wg.Done()
}

func (c *Client) transport(t *tenant) *http.Transport {
	var proxy func(*http.Request) (*url.URL, error)
	if c.proxy != nil {
		proxy = func(r *http.Request) (*url.URL, error) { return traceProxy(r, c.proxy) }
	}
	transport := line.Transport(c.config.IdleTimeout)
	transport.Proxy = proxy
	transport.DialContext = func(ctx context.Context, _, addr string) (net.Conn, error) {
		return c.dial(ctx, t, addr)
	}
	transport.TLSClientConfig = &tls.Config{RootCAs: c.config.Roots, ClientSessionCache: t.sessions, Time: fleetclock.Now}
	transport.TLSHandshakeTimeout = c.config.Timeout
	transport.ForceAttemptHTTP2 = true
	transport.DisableCompression = true
	transport.MaxIdleConns, transport.MaxIdleConnsPerHost = c.config.MaxIdlePerTenant, c.config.MaxIdlePerTenant
	transport.MaxResponseHeaderBytes = line.MaxAnswerHead
	transport.ProxyConnectHeader = http.Header{"User-Agent": {""}}
	transport.HTTP2 = &http.HTTP2Config{MaxReceiveBufferPerStream: 1 << 20}
	if c.config.Ping > 0 {
		transport.HTTP2 = line.Pings(transport.HTTP2, c.config.Ping, c.config.PingAnswer)
	}
	return transport
}

func (c *Client) dial(ctx context.Context, t *tenant, addr string) (net.Conn, error) {
	host, portText, err := net.SplitHostPort(addr)
	if err != nil {
		return nil, err
	}
	port, err := strconv.ParseUint(portText, 10, 16)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeoutCause(ctx, c.config.Timeout, ErrTimeout)
	defer cancel()
	to := dial.Target{Tenant: t.name, Host: host, Port: uint16(port)}
	if hop, ok := ctx.Value(hopTarget{}).(dial.Target); ok {
		to.Redirect, to.From, to.Scheme = hop.Redirect, hop.From, hop.Scheme
	}
	raw, err := c.config.Dialer.Dial(ctx, to)
	var limit *dial.LimitError
	for attempt := 0; errors.As(err, &limit) && attempt < 2; attempt++ {
		c.mu.Lock()
		freed := c.freed
		c.mu.Unlock()
		c.mu.Lock()
		pools := t.pools()
		c.mu.Unlock()
		closeIdle(pools)
		if attempt == 1 {
			select {
			case <-freed:
			case <-time.After(closeGrace):
			case <-ctx.Done():
			}
		}
		raw, err = c.config.Dialer.Dial(ctx, to)
	}
	if err != nil {
		return nil, err
	}
	conn := &originConn{Conn: raw, client: c, closed: make(chan struct{})}
	conn.began.Store(unasked)
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		_ = raw.Close()
		return nil, ErrClosed
	}
	c.conns[conn] = struct{}{}
	c.mu.Unlock()
	return conn, nil
}

type hopTarget struct{}

const closeGrace = 100 * time.Millisecond

type originConn struct {
	*dial.Conn
	client  *Client
	once    sync.Once
	closed  chan struct{}
	written atomic.Int64
	refuse  atomic.Bool
	began   atomic.Int64
	broken  atomic.Bool
	why     error
	heard   heard

	resting    sync.Mutex
	uses       int
	rest       *time.Timer
	restsUntil time.Time
	letGo      atomic.Bool
}

func rawConn(conn net.Conn) (raw *originConn, h2 bool) {
	for {
		switch c := conn.(type) {
		case *originConn:
			return c, h2
		case *tls.Conn:
			h2 = h2 || c.ConnectionState().NegotiatedProtocol == "h2"
			conn = c.NetConn()
		default:
			return nil, h2
		}
	}
}

const unasked = -1

func (c *originConn) Write(p []byte) (int, error) {
	if c.refuse.Load() {
		return 0, errSentAlready
	}
	if c.broken.Load() {
		return len(p), nil
	}
	n, err := c.Conn.Write(p)
	written := c.written.Add(int64(n))
	if err == nil {
		return n, nil
	}
	if began := c.began.Load(); began == unasked || began == written || errors.Is(err, net.ErrClosed) {
		return n, err
	}
	c.why = err
	c.broken.Store(true)
	return len(p), nil
}

func (c *originConn) ReadFrom(r io.Reader) (int64, error) {
	return io.Copy(struct{ io.Writer }{c}, r)
}

func (c *originConn) Close() error {
	err := net.ErrClosed
	c.once.Do(func() {
		close(c.closed)
		c.resting.Lock()
		if c.rest != nil {
			c.rest.Stop()
		}
		c.resting.Unlock()
		err = c.Conn.Close()
		c.client.mu.Lock()
		delete(c.client.conns, c)
		close(c.client.freed)
		c.client.freed = make(chan struct{})
		c.client.mu.Unlock()
	})
	return err
}

func (c *Client) Do(ctx context.Context, r *Request) (_ *Response, err error) {
	if r.Body != nil && r.Body.Stream != nil {
		defer func() {
			if err != nil {
				r.Body.Stream.Cancel(err)
			}
		}()
	}
	t, err := c.enter(r.Tenant)
	if err != nil {
		r.Pass.Drop()
		return nil, &Error{Kind: Failed, Err: err}
	}
	defer c.leave(t)
	if err := r.Pass.Wait(ctx); err != nil {
		if ctx.Err() != nil {
			return nil, &Error{Kind: Aborted, Err: err}
		}
		return nil, err
	}
	h, err := newHop(r)
	if err != nil {
		return nil, err
	}
	asked := h.url
	for {
		to := target(r.Tenant, h.url)
		if to.Redirect = h.left; to.Redirect {
			to.From = h.previous[len(h.previous)-1].Hostname()
		}
		if err := c.config.Dialer.Admit(to); err != nil {
			traceRefused(ctx, h, err)
			return nil, &Error{Kind: Failed, URL: asked, Err: err}
		}
		response, body, err := c.exchange(ctx, t, h, to)
		if err != nil {
			if ctx.Err() != nil {
				return nil, &Error{Kind: Aborted, Err: err}
			}
			return nil, failed(asked, err)
		}
		again, err := h.next(response.StatusCode, response.Header, r.Redirect, r.Budget)
		traceRedirect(ctx, h, response, again, err)
		if again {
			body.drain(response)
		}
		if err != nil || again {
			_ = body.Close()
		}
		if err != nil {
			return nil, err
		}
		if !again {
			body.trace = traceBody(ctx)
			return &Response{
				Status: response.StatusCode, Header: response.Header, Body: body,
				URL: h.url.String(), Redirects: len(h.previous),
			}, nil
		}
	}
}

func (c *Client) exchange(ctx context.Context, t *tenant, h *hop, to dial.Target) (*http.Response, *ResponseBody, error) {
	c.wg.Add(1)
	ex := newExchange(c.ctx, c.config.Timeout, c.wg.Done)
	ex.ctx = context.WithValue(trace.Carry(ex.ctx, ctx), hopTarget{}, to)
	stopFollowing := context.AfterFunc(ctx, func() { ex.fail(context.Cause(ctx)) })
	request, err := h.request(ex)
	var response *http.Response
	origin := h.origin()
	p := c.poolOf(t, origin)
	if err == nil {
		response, err = roundTrip(p.transport, request)
		ex.reached()
	}
	if !stopFollowing() && err == nil {
		err = context.Cause(ctx)
	}
	if err != nil {
		if ctx.Err() != nil {
			if silent := ex.unheard(); silent != nil {
				silent.heard.ask(c.config.PingAnswer, func() { c.giveUp(ctx, t, origin, p, silent) })
			}
		}
		err = ex.cause(err)
		ex.fail(err)
		if response != nil {
			_ = response.Body.Close()
		}
		return nil, nil, err
	}
	if timeout, ok := announced(response.Header); ok && response.ProtoMajor == 1 {
		ex.restSaid, ex.rest = true, restOf(timeout, c.config.LetGo)
		if response.Body == http.NoBody {
			ex.rests()
		}
	}
	body := &ResponseBody{ex: ex, r: response.Body}
	if response.ProtoMajor == 1 && response.ContentLength < 0 && len(response.TransferEncoding) == 0 {
		if conn := ex.conn.Load(); conn != nil {
			if secure, ok := (*conn).(*tls.Conn); ok {
				if raw, ok := secure.NetConn().(*originConn); ok {
					body.truncated = raw.SawEOF
				}
			}
		}
	}
	return response, body, nil
}

func (h *hop) request(ex *exchange) (*http.Request, error) {
	header := h.header.Clone()
	ctx := httptrace.WithClientTrace(ex.ctx, &httptrace.ClientTrace{
		GetConn:      func(string) { ex.reaching() },
		WroteHeaders: func() { ex.wrote.Store(true) },
		GotConn: func(info httptrace.GotConnInfo) {
			ex.reached()
			ex.conn.Store(&info.Conn)
			ex.gotConn(info.Conn)
			if secure, ok := info.Conn.(*tls.Conn); ok && secure.ConnectionState().NegotiatedProtocol == "h2" {
				header.Del("Connection")
				header.Del("Upgrade")
			}
		},
	})
	request := (&http.Request{
		Method: h.method, URL: h.url, Host: h.host, Header: header,
		Proto: "HTTP/1.1", ProtoMajor: 1, ProtoMinor: 1,
	}).WithContext(ctx)
	if httpguts.HeaderValuesContainsToken(header["Connection"], "close") {
		request.Close = true
		header.Del("Connection")
	}
	if header.Get("User-Agent") == "" {
		header["User-Agent"] = nil
	}
	declared := stream.Unknown
	if text := header.Get("Content-Length"); text != "" {
		n, err := strconv.ParseInt(text, 10, 64)
		if err != nil || n < 0 {
			return nil, &Error{Kind: BadRequest, Err: errors.New("invalid content-length")}
		}
		declared = n
	}
	header.Del("Content-Length")
	switch {
	case h.body == nil:
	case h.body.Stream != nil:
		h.gone = true
		if sized, ok := h.body.Stream.(interface{ Length() int64 }); ok && declared == stream.Unknown && sized.Length() >= 0 {
			declared = sized.Length()
		}
		if declared == 0 {
			h.body.Stream.Cancel(stream.ErrFinished)
			break
		}
		source := stream.NewUploader(h.body.Stream, declared)
		ex.mu.Lock()
		ex.upload = source
		ex.mu.Unlock()
		request.ContentLength = declared
		if declared == stream.Unknown {
			request.TransferEncoding = []string{"chunked"}
		}
		request.GetBody = ex.again
		request.Body = &upload{ex: ex, source: source}
	default:
		length := int64(len(h.body.Bytes))
		if declared != stream.Unknown && declared != length {
			return nil, &stream.LengthError{Declared: declared, Got: length, Over: length > declared}
		}
		request.ContentLength = length
		if length == 0 {
			request.Body = http.NoBody
			request.TransferEncoding = []string{"identity"}
			break
		}
		request.GetBody = func() (io.ReadCloser, error) { return &upload{ex: ex, rest: h.body.Bytes}, nil }
		request.Body, _ = request.GetBody()
	}
	return request, nil
}
