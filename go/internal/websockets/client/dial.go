package client

import (
	"context"
	"crypto/sha1"
	"crypto/x509"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
	"golang.org/x/net/http/httpguts"

	"github.com/Cell-Objects/mitosis-go/go/internal/egress/dial"
	"github.com/Cell-Objects/mitosis-go/go/internal/egress/gate"
	"github.com/Cell-Objects/mitosis-go/go/internal/line"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/parts"
)

type Config struct {
	Dialer                 *dial.Dialer   `required:"the egress policy: it admits and dials every connection"`
	Roots                  *x509.CertPool `optional:"what fetch() trusts (dial.FetchRoots)"`
	Handshake              time.Duration
	WriteStall             time.Duration
	Linger                 time.Duration
	MaxMessage, MaxBacklog int
}

type Client struct{ config Config }

func New(config Config) *Client {
	parts.Must(config)
	if config.Roots == nil {
		config.Roots = dial.FetchRoots()
	}
	for value, standard := range map[*time.Duration]time.Duration{
		&config.Handshake: 10 * time.Second, &config.WriteStall: 60 * time.Second, &config.Linger: 2 * time.Second,
	} {
		if *value <= 0 {
			*value = standard
		}
	}
	for _, value := range []*int{&config.MaxMessage, &config.MaxBacklog} {
		if *value <= 0 {
			*value = 32 << 20
		}
	}
	return &Client{config}
}

func (c *Client) Waits() (handshake, stall, linger time.Duration) {
	return c.config.Handshake, c.config.WriteStall, c.config.Linger
}

type Request struct {
	Tenant    string
	Pass      *gate.Pass
	URL       string
	Header    http.Header
	Protocols []string
}

type Declined struct {
	Status int
	Header http.Header
	Body   io.ReadCloser
}

func (d *Declined) Error() string {
	reason := http.StatusText(d.Status)
	if reason == "" {
		reason = "<unknown status code>"
	}
	return fmt.Sprintf("server refused the upgrade: %d %s", d.Status, reason)
}

type Error struct {
	Text string
	Err  error
}

func (e *Error) Error() string { return e.Text }
func (e *Error) Unwrap() error { return e.Err }

var (
	errTimeout   = errors.New("handshake timeout")
	errTruncated = errors.New("the connection ended without a TLS close")
)

func (c *Client) Dial(ctx context.Context, r Request) (*Conn, error) {
	if err := r.Pass.Wait(ctx); err != nil {
		return nil, err
	}
	conn, err := c.dial(ctx, r)
	if errors.Is(err, errTimeout) {
		return nil, &Error{Text: fmt.Sprintf("outbound WebSocket handshake timed out after %dms", c.config.Handshake.Milliseconds()), Err: errTimeout}
	}
	return conn, err
}

var ownHeaders = map[string]bool{
	"Host": true, "Upgrade": true, "Connection": true, "Sec-Websocket-Key": true, "Sec-Websocket-Version": true,
	"Sec-Websocket-Protocol": true, "Sec-Websocket-Extensions": true,
}

func (c *Client) dial(ctx context.Context, r Request) (*Conn, error) {
	u, err := dial.ParseURL(r.URL)
	if err != nil {
		return nil, &Error{Text: "parse WebSocket URL", Err: err}
	}
	port := uint64(80)
	switch u.Scheme {
	case "ws", "http":
	case "wss", "https":
		port = 443
	default:
		return nil, &Error{Text: "not a WebSocket scheme: " + u.Scheme}
	}
	if text := u.Port(); text != "" {
		if port, err = strconv.ParseUint(text, 10, 16); err != nil {
			return nil, &Error{Text: "parse WebSocket URL", Err: err}
		}
	}
	if u.Hostname() == "" {
		return nil, &Error{Text: "parse WebSocket URL", Err: errors.New("the URL has no host")}
	}
	u.RawQuery = strings.ReplaceAll(u.RawQuery, " ", "%20")
	header := http.Header{"User-Agent": nil}
	for name, values := range r.Header {
		name = http.CanonicalHeaderKey(name)
		if ownHeaders[name] || slices.Contains(dial.VisitorAddress, name) || !httpguts.ValidHeaderFieldName(name) {
			continue
		}
		for _, value := range values {
			if httpguts.ValidHeaderFieldValue(value) {
				header[name] = append(header[name], value)
			}
		}
	}
	for _, protocol := range r.Protocols {
		if !httpguts.ValidHeaderFieldValue(protocol) {
			return nil, &Error{Text: "invalid WebSocket subprotocol"}
		}
	}
	if err := c.config.Dialer.Admit(dial.Target{Tenant: r.Tenant, Host: u.Hostname(), Port: uint16(port), Channel: dial.WebSocket, Scheme: u.Scheme}); err != nil {
		return nil, &Error{Text: dialFailure(u.Host, err), Err: err}
	}

	live, end := context.WithCancelCause(context.Background())
	timer := time.AfterFunc(c.config.Handshake, func() { end(errTimeout) })
	stop := context.AfterFunc(ctx, func() { end(context.Cause(ctx)) })
	h := &handshake{client: c, tenant: r.Tenant, authority: u.Host, protocols: r.Protocols}
	ws, response, err := websocket.Dial(live, u.String(), &websocket.DialOptions{
		HTTPClient: &http.Client{
			Transport:     h,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
		HTTPHeader: header, Subprotocols: r.Protocols,
	})
	inTime, wanted := timer.Stop(), stop()
	if !inTime || !wanted {
		end(nil)
		if ws != nil {
			_ = ws.CloseNow()
		}
		if h.declined != nil {
			_ = h.declined.Body.Close()
		}
		return nil, &Error{Text: "WebSocket handshake with " + u.Host, Err: context.Cause(live)}
	}
	switch {
	case h.declined != nil:
		body := &declinedBody{ReadCloser: h.declined.Body, end: end}
		if h.secure && h.declined.ContentLength < 0 && len(h.declined.TransferEncoding) == 0 {
			body.truncated = h.dialed.SawEOF
		}
		return nil, &Declined{Status: h.declined.StatusCode, Header: h.declined.Header, Body: body}
	case err != nil:
		end(nil)
		if h.failure != nil {
			return nil, h.failure
		}
		return nil, &Error{Text: "WebSocket handshake with " + u.Host, Err: err}
	}
	ws.SetReadLimit(int64(c.config.MaxMessage))
	return &Conn{
		Protocol: ws.Subprotocol(), Header: response.Header,
		config: c.config, ws: ws, raw: h.raw, release: end, wake: make(chan struct{}, 1), room: make(chan struct{}),
	}, nil
}

type handshake struct {
	client    *Client
	tenant    string
	authority string
	protocols []string

	raw      *stallConn
	dialed   *dial.Conn
	secure   bool
	declined *http.Response
	failure  *Error
}

func (h *handshake) RoundTrip(r *http.Request) (*http.Response, error) {
	transport := line.Transport(0)
	transport.MaxResponseHeaderBytes = line.MaxAnswerHead
	transport.DialContext = func(ctx context.Context, _, addr string) (net.Conn, error) { return h.connect(ctx, addr) }
	transport.DialTLSContext = func(ctx context.Context, _, addr string) (net.Conn, error) {
		conn, err := h.connect(ctx, addr)
		if err != nil {
			return nil, err
		}
		h.secure = true
		secure, err := dial.Handshake(ctx, conn, r.URL.Hostname(), h.client.config.Roots)
		if err != nil {
			h.failure = &Error{Text: "TLS handshake with " + h.authority, Err: err}
			return nil, err
		}
		return secure, nil
	}
	transport.DisableKeepAlives, transport.DisableCompression = true, true
	response, err := transport.RoundTrip(r)
	if err != nil {
		return nil, err
	}
	if response.StatusCode != http.StatusSwitchingProtocols {
		h.declined = response
		empty := *response
		empty.Body = http.NoBody
		return &empty, nil
	}
	switch protocol := response.Header.Get("Sec-WebSocket-Protocol"); {
	case response.Header.Get("Sec-WebSocket-Accept") != acceptKey(r.Header.Get("Sec-WebSocket-Key")):
		h.failure = &Error{Text: "server returned an invalid Sec-WebSocket-Accept"}
	case protocol != "" && !contains(h.protocols, protocol):
		h.failure = &Error{Text: "server selected an unrequested WebSocket subprotocol"}
	}
	if h.failure != nil {
		_ = response.Body.Close()
		return nil, h.failure
	}
	return response, nil
}

func (h *handshake) connect(ctx context.Context, addr string) (net.Conn, error) {
	host, portText, err := net.SplitHostPort(addr)
	if err != nil {
		return nil, err
	}
	port, err := strconv.ParseUint(portText, 10, 16)
	if err != nil {
		return nil, err
	}
	raw, err := h.client.config.Dialer.Dial(ctx, dial.Target{Tenant: h.tenant, Host: host, Port: uint16(port), Channel: dial.WebSocket})
	if err != nil {
		h.failure = &Error{Text: dialFailure(h.authority, err), Err: err}
		return nil, err
	}
	h.dialed, h.raw = raw, &stallConn{Conn: raw}
	h.raw.limit.Store(int64(h.client.config.WriteStall))
	return h.raw, nil
}

func dialFailure(authority string, err error) string {
	var denied *dial.Denied
	if errors.As(err, &denied) {
		return denied.Error()
	}
	return "connect " + authority
}

func contains(list []string, s string) bool {
	for _, v := range list {
		if v == s {
			return true
		}
	}
	return false
}

func acceptKey(key string) string {
	sum := sha1.Sum([]byte(key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"))
	return base64.StdEncoding.EncodeToString(sum[:])
}

type declinedBody struct {
	io.ReadCloser
	end       context.CancelCauseFunc
	truncated func() bool
}

func (b *declinedBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	if outcome.Ended(err) && b.truncated != nil && b.truncated() {
		err = errTruncated
	}
	return n, err
}

func (b *declinedBody) Close() error {
	b.end(nil)
	return b.ReadCloser.Close()
}

type stallConn struct {
	net.Conn
	limit atomic.Int64
}

func (c *stallConn) Write(p []byte) (n int, err error) {
	for len(p) > 0 {
		_ = c.Conn.SetWriteDeadline(time.Now().Add(time.Duration(c.limit.Load())))
		m, err := c.Conn.Write(p[:min(len(p), 64<<10)])
		n += m
		if err != nil {
			return n, err
		}
		p = p[m:]
	}
	return n, nil
}

func (c *Client) Over(ctx context.Context, stream net.Conn) (*Conn, error) {
	raw := &stallConn{Conn: stream}
	raw.limit.Store(int64(c.config.WriteStall))
	ws, response, err := websocket.Dial(ctx, "ws://stream/", &websocket.DialOptions{
		HTTPClient: &http.Client{Transport: headless{raw}},
	})
	if err != nil {
		_ = stream.Close()
		return nil, &Error{Text: "WebSocket over a stream", Err: err}
	}
	ws.SetReadLimit(int64(c.config.MaxMessage))
	_, end := context.WithCancelCause(context.Background())
	return &Conn{
		Protocol: ws.Subprotocol(), Header: response.Header,
		config: c.config, ws: ws, raw: raw, release: end, wake: make(chan struct{}, 1), room: make(chan struct{}),
	}, nil
}

type headless struct{ stream *stallConn }

func (h headless) RoundTrip(r *http.Request) (*http.Response, error) {
	return &http.Response{
		Status: "101 Switching Protocols", StatusCode: http.StatusSwitchingProtocols,
		Proto: "HTTP/1.1", ProtoMajor: 1, ProtoMinor: 1, Request: r,
		Header: http.Header{
			"Upgrade": {"websocket"}, "Connection": {"Upgrade"},
			"Sec-Websocket-Accept": {acceptKey(r.Header.Get("Sec-WebSocket-Key"))},
		},
		Body: h.stream,
	}, nil
}
