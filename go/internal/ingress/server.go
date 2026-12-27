package ingress

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/peerauth"
	"github.com/Cell-Objects/mitosis-go/go/internal/ingress/cellcall"
	"github.com/Cell-Objects/mitosis-go/go/internal/ingress/stall"
	"github.com/Cell-Objects/mitosis-go/go/internal/line"
	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
	"github.com/Cell-Objects/mitosis-go/go/internal/peertunnel"
	policyline "github.com/Cell-Objects/mitosis-go/go/internal/policy/line"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/parts"
	"github.com/Cell-Objects/mitosis-go/go/internal/trace"
	wstunnel "github.com/Cell-Objects/mitosis-go/go/internal/websockets/tunnel"
)

const maxHeadBytes = 8192 + 4096*100

type Server struct {
	config Config
	ctx    context.Context
	cancel context.CancelCauseFunc

	public, internal *http.Server
	admission        admission
	splices          *wstunnel.Splices
	ready            atomic.Bool
	recovering       atomic.Bool
	running          atomic.Int64
	serving          sync.WaitGroup
	conns            connections
	otherName        sync.Once
	visitors         visitors
}

type connections struct {
	mu   sync.Mutex
	open map[net.Conn]http.ConnState
}

func (c *connections) track(conn net.Conn, state http.ConnState) {
	c.mu.Lock()
	defer c.mu.Unlock()
	switch state {
	case http.StateHijacked, http.StateClosed:
		delete(c.open, conn)
	default:
		if c.open == nil {
			c.open = map[net.Conn]http.ConnState{}
		}
		c.open[conn] = state
	}
}

func (c *connections) active() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := 0
	for _, state := range c.open {
		if state == http.StateActive {
			n++
		}
	}
	return n
}

func New(config Config) *Server {
	parts.Must(config)
	if config.MaxBody == 0 {
		config.MaxBody = MaxRequestBody
	}
	if config.Lines == (policyline.Rules{}) {
		config.Lines = policyline.Defaults()
	}
	if config.StallLimit == 0 {
		config.StallLimit = config.Lines.Visitor.NotReading
	}
	s := &Server{config: config, splices: config.Splices}
	s.visitors.limit, s.visitors.every = int64(config.VisitorConnections), roomEvery
	if s.splices == nil {
		s.splices = &wstunnel.Splices{Linger: config.Lines.Visitor.Socket.Close}
	}
	s.ctx, s.cancel = context.WithCancelCause(context.Background())
	visitor, peer := config.Lines.Visitor, config.Lines.Peer
	s.public = s.httpServer("public", visitor.Head, visitor.Idle, func(w http.ResponseWriter, r *http.Request) {
		if isHTTP2Preface(r) {
			endUnanswered(w)
			return
		}
		x := s.newExchange(w, r)
		x.held, x.candid = config.Unfinished.Begin(x.giveWay), config.ShowErrors
		x.run(s.servePublic)
	})
	s.internal = s.httpServer("internal", peer.Idle, peer.Idle, s.gate)
	peertunnel.Configure(s.internal, peer)
	s.recovering.Store(true)
	return s
}

func isHTTP2Preface(r *http.Request) bool {
	return r.Method == "PRI" && r.RequestURI == "*" && r.ProtoMajor == 2 && r.ProtoMinor == 0
}

func endUnanswered(w http.ResponseWriter) {
	conn, _, err := http.NewResponseController(w).Hijack()
	if err != nil {
		panic(http.ErrAbortHandler)
	}
	_ = conn.Close()
}

func (s *Server) httpServer(surface string, head, idle time.Duration, handle http.HandlerFunc) *http.Server {
	server := line.Server(head, idle)
	server.Handler = trace.Handler(trace.Ingress, "ingress."+surface, handle)
	server.MaxHeaderBytes = maxHeadBytes - 4096
	server.ErrorLog = slog.NewLogLogger(s.config.Log.With("surface", surface).Handler(), slog.LevelWarn)
	server.ConnContext, server.ConnState = connContext, s.conns.track
	server.DisableGeneralOptionsHandler = true
	return server
}

func (s *Server) gate(w http.ResponseWriter, r *http.Request) {
	admitted := s.config.Operator.Admit(r)
	x := s.newExchange(w, r)
	x.uncounted, x.candid = strings.HasPrefix(x.path, "/peer/"), true
	x.run(func(x *exchange) {
		switch {
		case r.ProtoMajor == 1 && tooManyHeaders(x.header):
			x.headTooLarge()
		case !admitted:
			x.traceRefused("operator_token")
			w.Header()["Www-Authenticate"] = []string{"Bearer"}
			x.markPeer()
			x.text(http.StatusUnauthorized, `{"error":"operator authentication required"}`)
		case s.recovering.Load():
			s.serveRecovery(x)
		default:
			s.serveInternal(x)
		}
	})
}

func (s *Server) serveRecovery(x *exchange) {
	if x.path == peerauth.ClockPath {
		s.config.Tunnel.ServeHTTP(x.w, x.passThrough())
		return
	}
	if x.path == "/peer/log/seal" || x.path == "/peer/log/tail" {
		s.peerLog(x)
		return
	}
	x.text(http.StatusServiceUnavailable, "predecessor recovery in progress")
}

func (s *Server) ServeInternal(listener net.Listener) {
	s.serve(s.internal, stallListener{listener, -1})
}

func (s *Server) ServePublic(listener net.Listener) {
	s.serve(s.public, visitorListener{stallListener{listener, s.config.StallLimit}, s})
}

func (s *Server) serve(server *http.Server, listener net.Listener) {
	s.serving.Go(func() {
		err := server.Serve(listener)
		if !errors.Is(err, http.ErrServerClosed) {
			s.config.Log.Error("a listener stopped", "event", "listener_failed", "address", listener.Addr(), logline.Error(err))
		}
	})
}

type stallListener struct {
	net.Listener
	limit time.Duration
}

func (l stallListener) Accept() (net.Conn, error) { return l.accept() }

func (l stallListener) accept() (*conn, error) {
	accepted, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	return &conn{Conn: stall.New(accepted, l.limit)}, nil
}

func (s *Server) EndRecovery() { s.recovering.Store(false) }

func (s *Server) SetReady() {
	s.recovering.Store(false)
	s.ready.Store(true)
}

func (s *Server) Draining() bool { return s.admission.isClosed() }

func (s *Server) BeginDrain() { s.admission.close() }

func (s *Server) EndConnections() {
	s.public.SetKeepAlivesEnabled(false)
	s.internal.SetKeepAlivesEnabled(false)
}

func (s *Server) InFlight() int { return s.admission.count() }

func (s *Server) Waiting() []string { return s.admission.describe() }

func (s *Server) Running() int { return int(s.running.Load()) }

func (s *Server) CutInFlight() { s.admission.cut() }

func (s *Server) Finish(ctx context.Context) {
	s.BeginDrain()
	var grace time.Duration
	if deadline, ok := ctx.Deadline(); ok {
		grace = time.Until(deadline).Round(time.Millisecond)
	}
	var ending sync.WaitGroup
	var cut atomic.Bool
	for _, server := range []*http.Server{s.public, s.internal} {
		ending.Go(func() {
			if server.Shutdown(ctx) != nil {
				cut.Store(true)
			}
		})
	}
	ending.Go(func() { s.splices.Wait(ctx) })
	ending.Go(func() { s.config.Sockets.Shutdown(ctx) })
	ending.Go(func() { s.config.Tunnel.Shutdown(ctx) })
	ending.Wait()
	s.cancel(cellcall.ErrShutdown)
	forced := 0
	if cut.Load() {
		forced = s.conns.active()
	}
	for range forced {
		s.config.Log.Warn("forced an HTTP connection closed after its graceful drain", "event", "connection_drain_forced",
			"grace_ms", grace.Milliseconds())
	}
	_, _ = s.public.Close(), s.internal.Close()
	s.splices.Cut()
	s.serving.Wait()
}

type admission struct {
	mu       sync.Mutex
	closed   bool
	requests map[*exchange]struct{}
}

func (a *admission) isClosed() bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.closed
}

func (a *admission) close() {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.closed = true
}

func (a *admission) enter(x *exchange) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.closed {
		return false
	}
	if a.requests == nil {
		a.requests = map[*exchange]struct{}{}
	}
	a.requests[x] = struct{}{}
	x.admit = func() {
		a.mu.Lock()
		defer a.mu.Unlock()
		delete(a.requests, x)
	}
	return true
}

func (a *admission) count() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return len(a.requests)
}

func (a *admission) describe() []string {
	a.mu.Lock()
	waiting := slices.SortedFunc(maps.Keys(a.requests), func(x, y *exchange) int { return x.began.Compare(y.began) })
	a.mu.Unlock()
	described := make([]string, len(waiting))
	for i, x := range waiting {
		described[i] = fmt.Sprintf("%s %s %v", x.r.Method, x.pathInLog(), time.Since(x.began).Round(time.Millisecond))
	}
	return described
}

func (a *admission) cut() {
	a.mu.Lock()
	defer a.mu.Unlock()
	for x := range a.requests {
		x.cancel(cellcall.ErrShutdown)
		x.body.interrupt()
	}
}
