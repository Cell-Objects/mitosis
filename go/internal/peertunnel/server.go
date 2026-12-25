package peertunnel

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/peerauth"
	"github.com/Cell-Objects/mitosis-go/go/internal/ingress/reply"
	"github.com/Cell-Objects/mitosis-go/go/internal/line"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/cellscope"
	policyline "github.com/Cell-Objects/mitosis-go/go/internal/policy/line"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
)

var (
	ErrPeerGone     = line.Cause("the calling node cut the call", policyline.CallerGone{How: policyline.HungUp})
	ErrShutdown     = line.Cause("the node is shutting down", policyline.NodeStops{})
	ErrBodyTooLarge = errors.New("cellobjects request body limit exceeded")
)

type Owner interface {
	Fetch(ctx context.Context, call *Fetch) *Answer
	RPC(ctx context.Context, call *RPC) *Answer
}

type Verifier interface {
	Source() string
	Verify(method, pathAndQuery string, header http.Header, body []byte, expectedTarget string) error
}

type Server struct {
	owner    Owner
	verifier Verifier
	log      *slog.Logger
	clock    http.HandlerFunc

	ctx    context.Context
	cancel context.CancelCauseFunc

	mu       sync.Mutex
	draining bool
	running  map[*call]struct{}
	calls    sync.WaitGroup
}

const unwindWait = 100 * time.Millisecond

func NewServer(owner Owner, verifier Verifier, log *slog.Logger) *Server {
	ctx, cancel := context.WithCancelCause(context.Background())
	return &Server{owner: owner, verifier: verifier, log: log, ctx: ctx, cancel: cancel, running: map[*call]struct{}{}}
}

func (s *Server) Shutdown(ctx context.Context) {
	s.mu.Lock()
	s.draining = true
	s.mu.Unlock()
	done := make(chan struct{})
	go func() { s.calls.Wait(); close(done) }()
	select {
	case <-done:
	case <-ctx.Done():
	}
	s.cancel(ErrShutdown)
	s.mu.Lock()
	cut := make([]*call, 0, len(s.running))
	for c := range s.running {
		cut = append(cut, c)
	}
	s.mu.Unlock()
	for _, c := range cut {
		c.cut()
	}
	timer := time.NewTimer(unwindWait)
	defer timer.Stop()
	select {
	case <-done:
	case <-timer.C:
	}
}

func (s *Server) enter(c *call) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.draining {
		return false
	}
	s.calls.Add(1)
	s.running[c] = struct{}{}
	return true
}

func (s *Server) exit(c *call) {
	s.mu.Lock()
	delete(s.running, c)
	s.mu.Unlock()
	s.calls.Done()
}

type provenKey struct{}

func ConnContext(ctx context.Context, _ net.Conn) context.Context {
	return context.WithValue(ctx, provenKey{}, new(atomic.Bool))
}

func (s *Server) admit(r *http.Request) error {
	proven, _ := r.Context().Value(provenKey{}).(*atomic.Bool)
	if proven != nil && proven.Load() {
		return nil
	}
	if err := s.verifier.Verify(r.Method, r.RequestURI, r.Header, nil, s.verifier.Source()); err != nil {
		return err
	}
	if proven != nil && r.ProtoMajor == 2 {
		proven.Store(true)
	}
	return nil
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set(peerauth.ResponseVersionHeader, fmt.Sprint(peerauth.ProtocolVersion))
	if r.URL.Path == peerauth.ClockPath && s.clock != nil {
		s.clock(w, r)
		return
	}
	if err := s.admit(r); err != nil {
		Deny(w, err)
		return
	}
	if r.Method != http.MethodPost || r.URL.Path != fetchPath && r.URL.Path != rpcPath {
		reply.Write(w, http.StatusNotFound, "unknown peer call")
		return
	}
	ctx, cancel := context.WithCancelCause(traceServe(s.ctx, r))
	defer cancel(nil)
	c := &call{w: w, r: r, control: http.NewResponseController(w), cancel: cancel}
	if !s.enter(c) {
		w.Header().Set(StaleRouteHeader, StaleRouteValue)
		reply.Write(w, http.StatusServiceUnavailable, ErrShutdown.Error())
		return
	}
	defer s.exit(c)
	defer context.AfterFunc(r.Context(), func() { cancel(ErrPeerGone) })()

	c.body = &requestBody{call: c, left: MaxForwardBody}
	defer c.leave()
	answer := s.dispatch(ctx, c)
	defer func() { _ = c.body.Close() }()
	defer answer.Close()
	c.respond(ctx, answer)
}

type call struct {
	w       http.ResponseWriter
	r       *http.Request
	control *http.ResponseController
	cancel  context.CancelCauseFunc
	body    *requestBody

	mu       sync.Mutex
	answered bool

	life     sync.RWMutex
	over     bool
	upgraded bool
}

func (c *call) use(f func()) bool {
	c.life.RLock()
	defer c.life.RUnlock()
	if !c.over {
		f()
	}
	return !c.over
}

func (c *call) leave() {
	now := time.Unix(1, 0)
	_ = c.control.SetReadDeadline(now)
	if c.upgraded {
		_ = c.control.SetWriteDeadline(now)
	}
	c.life.Lock()
	c.over = true
	c.life.Unlock()
}

func (c *call) cut() {
	c.use(func() {
		past := time.Unix(1, 0)
		_ = c.control.SetReadDeadline(past)
		_ = c.control.SetWriteDeadline(past)
	})
}

func (s *Server) dispatch(ctx context.Context, c *call) *Answer {
	header := c.r.Header
	scope, _ := visible(header.Get(scopeHeader))
	if !cellscope.ValidCellScope(scope) {
		return MalformedScope()
	}
	name, _ := visible(header.Get(nameHeader))
	if c.r.URL.Path == rpcPath {
		return s.rpc(ctx, scope, name, c)
	}
	fetch := &Fetch{
		Scope: scope, Name: name, Method: header.Get(methodHeader), URL: header.Get(urlHeader),
		CapacityHandoff: len(header[handoffHeader]) > 0, Header: fromAppHeader(header),
	}
	if id, ok := ParseRequestID(header.Get(requestIDHeader)); ok {
		fetch.RequestID = id
	}
	if c.r.ContentLength != 0 && !asksForWebSocket(fetch.Header) {
		fetch.Body = Body{Stream: c.body, Length: c.r.ContentLength}
	}
	return s.owner.Fetch(ctx, fetch)
}

func (s *Server) rpc(ctx context.Context, scope, name string, c *call) *Answer {
	header := c.r.Header
	rpc := &RPC{Scope: scope, Name: name, JSON: header.Get("Content-Type") != "application/octet-stream"}
	var ok bool
	if rpc.Method, ok = visible(header.Get(rpcMethodHeader)); !ok || len(header[rpcMethodHeader]) == 0 {
		return Text(http.StatusBadRequest, "RPC method header is missing")
	}
	if c.r.ContentLength > MaxForwardBody {
		return Text(http.StatusRequestEntityTooLarge, "request body too large")
	}
	if !rpc.JSON && (c.r.ContentLength > RPCInline || c.r.ContentLength < 0) {
		rpc.ArgsStream, rpc.ArgsLength = c.body, c.r.ContentLength
		return s.owner.RPC(ctx, rpc)
	}
	var err error
	if rpc.Args, err = io.ReadAll(c.body); err != nil {
		if errors.Is(err, ErrBodyTooLarge) {
			return Text(http.StatusRequestEntityTooLarge, "request body too large")
		}
		return Text(http.StatusBadRequest, "invalid RPC body: "+err.Error())
	}
	if rpc.JSON && !utf8.Valid(rpc.Args) {
		return Text(http.StatusBadRequest, "JSON RPC arguments are not UTF-8")
	}
	return s.owner.RPC(ctx, rpc)
}

func Deny(w http.ResponseWriter, err error) {
	status := http.StatusUnauthorized
	var verify peerauth.VerifyError
	if errors.As(err, &verify) {
		status = verify.Status()
		if verify == peerauth.WrongTarget {
			w.Header().Set(StaleRouteHeader, StaleRouteValue)
		}
	}
	reply.Write(w, status, err.Error())
}

func Text(status int, body string) *Answer {
	return &Answer{Status: status, Header: reply.Header([]byte(body)), Body: Body{Bytes: []byte(body)}}
}

func MalformedScope() *Answer {
	return Text(http.StatusBadRequest, `{"error":"malformed_cell_scope"}`)
}

func bodyAllowed(method string, status int) bool {
	return method != http.MethodHead && status >= 200 && status != http.StatusNoContent && status != http.StatusNotModified
}

func (c *call) abort(cause error) {
	c.cancel(cause)
	panic(http.ErrAbortHandler)
}

func (c *call) respond(ctx context.Context, answer *Answer) {
	c.mu.Lock()
	c.answered = true
	c.mu.Unlock()
	out := c.w.Header()
	appHeader(out, answer.Header)
	if answer.Stale() {
		out.Set(StaleRouteHeader, StaleRouteValue)
	}
	if len(answer.Header[HandlerFailureHeader]) > 0 {
		out.Set(HandlerFailureHeader, "1")
	}
	out.Set(statusHeader, strconv.Itoa(answer.Status))
	if answer.Upgrade != nil && answer.Status == http.StatusSwitchingProtocols {
		sent := c.sendHead()
		c.upgraded = true
		answer.Upgrade(&ownerStream{call: c})
		if !sent {
			c.abort(ErrPeerGone)
		}
		return
	}
	length := int64(len(answer.Body.Bytes))
	if answer.Body.Stream != nil {
		length = answer.Body.Length
	}
	hasBody := bodyAllowed(c.r.Header.Get(methodHeader), answer.Status)
	if hasBody && length >= 0 {
		out.Set("Content-Length", strconv.FormatInt(length, 10))
	}
	c.head()
	switch {
	case !hasBody:
	case answer.Body.Stream == nil:
		if _, err := c.w.Write(answer.Body.Bytes); err != nil {
			c.abort(ErrPeerGone)
		}
	default:
		defer context.AfterFunc(ctx, func() { _ = answer.Body.Stream.Close() })()
		c.copy(ctx, answer.Body.Stream, length)
	}
}

func (c *call) head() {
	if !c.sendHead() {
		c.abort(ErrPeerGone)
	}
}

func (c *call) sendHead() bool {
	c.w.WriteHeader(http.StatusOK)
	return c.control.Flush() == nil
}

func (c *call) copy(ctx context.Context, from io.Reader, length int64) {
	buffer := make([]byte, 64<<10)
	sent := int64(0)
	for {
		n, readErr := from.Read(buffer)
		if ctx.Err() != nil {
			c.abort(context.Cause(ctx))
		}
		if n > 0 {
			if sent += int64(n); length >= 0 && sent > length {
				c.abort(errors.New("the body is longer than its declared length"))
			}
			_, err := c.w.Write(buffer[:n])
			if err == nil {
				err = c.control.Flush()
			}
			if err != nil {
				c.abort(ErrPeerGone)
			}
		}
		if outcome.Ended(readErr) {
			if length >= 0 && sent != length {
				c.abort(errors.New("the body is shorter than its declared length"))
			}
			return
		}
		if readErr != nil {
			c.abort(readErr)
		}
	}
}

type requestBody struct {
	call *call

	mu     sync.Mutex
	asked  bool
	left   int64
	closed bool
}

func (b *requestBody) Read(p []byte) (int, error) {
	b.mu.Lock()
	closed, asked, left := b.closed, b.asked, b.left
	b.asked = true
	b.mu.Unlock()
	if closed {
		return 0, net.ErrClosed
	}
	var n int
	var err error
	alive := b.call.use(func() {
		if !asked {
			b.call.mu.Lock()
			if !b.call.answered {
				b.call.w.WriteHeader(http.StatusContinue)
			}
			b.call.mu.Unlock()
		}
		if len(p) > 0 {
			n, err = b.call.r.Body.Read(p[:min(int64(len(p)), left+1)])
		}
	})
	if !alive {
		return 0, net.ErrClosed
	}
	if int64(n) > left {
		return 0, ErrBodyTooLarge
	}
	b.mu.Lock()
	b.left -= int64(n)
	b.mu.Unlock()
	return n, err
}

func (b *requestBody) Close() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if !b.closed {
		b.closed = true
		b.call.use(func() { _ = b.call.control.SetReadDeadline(time.Unix(1, 0)) })
	}
	return nil
}

type ownerStream struct {
	call *call
	mu   sync.Mutex
}

func (s *ownerStream) Read(p []byte) (n int, err error) {
	if !s.call.use(func() { n, err = s.call.r.Body.Read(p) }) {
		return 0, net.ErrClosed
	}
	return n, err
}

func (s *ownerStream) Write(p []byte) (n int, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	alive := s.call.use(func() {
		if n, err = s.call.w.Write(p); err == nil {
			err = s.call.control.Flush()
		}
	})
	if !alive {
		return 0, net.ErrClosed
	}
	return n, err
}

func (s *ownerStream) Close() error {
	return s.SetDeadline(time.Unix(1, 0))
}

func (s *ownerStream) LocalAddr() net.Addr  { return streamAddr("owner") }
func (s *ownerStream) RemoteAddr() net.Addr { return streamAddr(s.call.r.RemoteAddr) }

func (s *ownerStream) SetDeadline(t time.Time) error {
	return errors.Join(s.SetReadDeadline(t), s.SetWriteDeadline(t))
}

func (s *ownerStream) SetReadDeadline(t time.Time) (err error) {
	s.call.use(func() { err = s.call.control.SetReadDeadline(t) })
	return err
}

func (s *ownerStream) SetWriteDeadline(t time.Time) (err error) {
	s.call.use(func() { err = s.call.control.SetWriteDeadline(t) })
	return err
}
