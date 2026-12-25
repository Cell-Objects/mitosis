package transport

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/peerauth"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/place"
	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
	"github.com/Cell-Objects/mitosis-go/go/internal/nodelog/wire"
	"github.com/Cell-Objects/mitosis-go/go/internal/trace"
)

const (
	MaxAppendBody  = 1<<30 + 1<<20
	MaxControlBody = 64 << 10
)

type Verifier interface {
	Source() string
	Verify(method, pathAndQuery string, headers http.Header, body []byte, expectedTarget string) error
	VerifyNames(headers http.Header) (peerauth.RequestNames, error)
	Names() place.Names
	SignAnswer(request http.Header, method, pathAndQuery string, status int, code peerauth.Code, body []byte) http.Header
}

type Follower interface {
	Appender
	Seal(req wire.SealReq) (wire.SealResp, error)
	Tail(req wire.TailReq) (wire.TailResp, error)
}

type Handler struct {
	store    Follower
	verifier Verifier
	clock    Clock
	log      *slog.Logger

	ctx    context.Context
	cancel context.CancelFunc
	mu     sync.Mutex
	closed bool
	served sync.WaitGroup
}

func NewHandler(store Follower, verifier Verifier, clock Clock, log *slog.Logger) *Handler {
	ctx, cancel := context.WithCancel(context.Background())
	return &Handler{store: store, verifier: verifier, clock: clock, log: log, ctx: ctx, cancel: cancel}
}

func (h *Handler) Close() {
	h.mu.Lock()
	h.closed = true
	h.mu.Unlock()
	h.cancel()
	h.served.Wait()
}

func (h *Handler) enterStream() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	if !h.closed {
		h.served.Add(1)
	}
	return !h.closed
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if trace.NodeLog.On() {
		trace.Handler(trace.NodeLog, "nodelog.follower", http.HandlerFunc(h.serve)).ServeHTTP(w, r)
		return
	}
	h.serve(w, r)
}

func (h *Handler) serve(w http.ResponseWriter, r *http.Request) {
	if h.store == nil {
		respond(w, http.StatusNotFound, "no follower store")
		return
	}
	entered := h.clock.Now()
	target := r.RequestURI
	if !strings.HasPrefix(target, "/") {
		target = r.URL.RequestURI()
	}
	path, _, _ := strings.Cut(target, "?")
	limit := int64(MaxControlBody)
	if path == AppendPath {
		limit = MaxAppendBody
	}
	var body []byte
	var err error
	if path != StreamPath {
		body, err = readBody(r, limit)
	} else if r.ProtoMajor < 2 {
		if err := http.NewResponseController(w).EnableFullDuplex(); err != nil {
			respond(w, http.StatusBadRequest, "stream requires a full-duplex connection")
			return
		}
	}
	if errors.Is(err, errBodyTooLarge) {
		respond(w, http.StatusRequestEntityTooLarge, err.Error())
		return
	}
	if err != nil {
		respond(w, http.StatusBadRequest, "invalid log body: "+err.Error())
		return
	}
	if err := h.verifier.Verify(r.Method, target, r.Header, body, h.verifier.Source()); err != nil {
		status := http.StatusUnauthorized
		var refusal interface{ Status() int }
		if errors.As(err, &refusal) {
			status = refusal.Status()
		}
		h.answer(w, r, target, peerauth.Signed(err), status, peerauth.CodeOf(err), err.Error())
		return
	}
	names, err := h.verifier.VerifyNames(r.Header)
	if err != nil {
		respond(w, http.StatusUnauthorized, err.Error())
		return
	}
	if here := h.verifier.Names(); !here.Place.IsZero() && !names.Target.Place.IsZero() && names.Target.Place != here.Place {
		h.answer(w, r, target, true, http.StatusConflict, peerauth.CodeNotMe, fmt.Sprintf("the request means place %s; this node %s is "+
			"place %s", names.Target.Place, h.verifier.Source(), here.Place))
		return
	}
	if r.Method != http.MethodPost {
		h.answer(w, r, target, true, http.StatusMethodNotAllowed, peerauth.NoCode, "method not allowed")
		return
	}
	if path == StreamPath {
		h.stream(w, r, target)
		return
	}
	var answer []byte
	switch path {
	case AppendPath:
		var req wire.AppendReq
		if req, err = wire.DecodeAppend(body); err == nil {
			collected := h.clock.Now()
			resp := h.store.AppendBatch(r.Context(), wire.NewAppendBatch(req))[0]
			h.log.Info("append routed",
				"event", "log_append_router",
				"collect_ms", (collected - entered).Milliseconds(),
				"append_ms", (h.clock.Now() - collected).Milliseconds(),
				"body_len", len(body))
			answer, err = json.Marshal(resp)
		}
	case SealPath:
		var req wire.SealReq
		if err = control(body, &req, &req.Leader); err == nil {
			var resp wire.SealResp
			if resp, err = h.store.Seal(req); err == nil {
				answer, err = json.Marshal(resp)
			}
		}
	case TailPath:
		var req wire.TailReq
		if err = control(body, &req, &req.Leader); err == nil {
			var resp wire.TailResp
			if resp, err = h.store.Tail(req); err == nil {
				answer = wire.EncodeTailResp(&resp)
			}
		}
	default:
		err = errors.New("unknown log endpoint")
	}
	if err != nil {
		h.answer(w, r, target, true, http.StatusBadRequest, peerauth.NoCode, err.Error())
		return
	}
	h.answer(w, r, target, true, http.StatusOK, peerauth.NoCode, string(answer))
}

func (h *Handler) answer(w http.ResponseWriter, r *http.Request, target string, signed bool, status int, code peerauth.Code, body string) {
	if signed {
		for name, values := range h.verifier.SignAnswer(r.Header, r.Method, target, status, code, []byte(body)) {
			w.Header()[name] = values
		}
	}
	respond(w, status, body)
}

func control(body []byte, req any, leader *string) error {
	if err := json.Unmarshal(body, req); err != nil {
		return err
	}
	if err := wire.ValidateLogLeader(*leader); err != nil {
		return fmt.Errorf("invalid log leader identity: %w", err)
	}
	return nil
}

var errBodyTooLarge = errors.New("request body too large")

func readBody(r *http.Request, limit int64) ([]byte, error) {
	if r.ContentLength > limit {
		return nil, errBodyTooLarge
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, limit+1))
	if int64(len(body)) > limit {
		return nil, errBodyTooLarge
	}
	return body, err
}

const plainText = "text/plain; charset=utf-8"

func contentType(body string) string {
	if trimmed := strings.TrimSpace(body); trimmed != "" && strings.ContainsRune("{[", rune(trimmed[0])) && json.Valid([]byte(body)) {
		return "application/json"
	}
	return plainText
}

func respond(w http.ResponseWriter, status int, body string) {
	w.Header().Set("Content-Type", contentType(body))
	w.Header().Set(versionHeader, versionText)
	w.Header().Set("Content-Length", strconv.Itoa(len(body)))
	w.WriteHeader(status)
	_, _ = io.WriteString(w, body)
}

func (h *Handler) stream(w http.ResponseWriter, r *http.Request, target string) {
	control := http.NewResponseController(w)
	if !h.enterStream() {
		h.answer(w, r, target, true, http.StatusServiceUnavailable, peerauth.NoCode, "shutting down")
		return
	}
	defer h.served.Done()
	_ = control.SetReadDeadline(time.Time{})
	_ = control.SetWriteDeadline(time.Time{})
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set(versionHeader, versionText)
	for name, values := range h.verifier.SignAnswer(r.Header, r.Method, target, http.StatusOK, peerauth.NoCode, nil) {
		w.Header()[name] = values
	}
	w.WriteHeader(http.StatusOK)
	if err := control.Flush(); err != nil {
		h.log.Debug("log stream could not start", logline.Error(err))
		return
	}
	stream := newBodyStream(w, r)
	err := ServeStream(h.ctx, stream, h.store, h.clock, h.log)
	stream.join()
	if err == nil {
		return
	}
	h.log.Debug("log stream ended", logline.Error(err))
	if r.ProtoMajor >= 2 {
		panic(http.ErrAbortHandler)
	}
}
