package peerauth

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"slices"
	"strconv"
	"sync"

	"github.com/Cell-Objects/mitosis-go/go/internal/alarm/fleetclock"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/arith"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/peer"
	"github.com/Cell-Objects/mitosis-go/go/internal/trace"
)

const (
	ProtocolVersion       uint16 = 5
	protocolVersionText          = "5"
	ResponseVersionHeader        = "X-Cells-Peer-Version"

	domain            = "cells-peer-request-v1"
	clockWindowMs     = 30_000
	replayRetentionMs = clockWindowMs * 2
	_                 = uint(replayRetentionMs - clockWindowMs)

	headerSource     = "X-Cells-Peer-Source"
	headerTarget     = "X-Cells-Peer-Target"
	headerTimestamp  = "X-Cells-Peer-Timestamp"
	headerNonce      = "X-Cells-Peer-Nonce"
	headerBodySha256 = "X-Cells-Peer-Body-Sha256"
	headerSignature  = "X-Cells-Peer-Signature"

	nonceSize = 16
)

type Key [32]byte

type VerifyError uint8

const (
	Unauthorized VerifyError = iota + 1
	WrongTarget
	IncompatibleVersion
	Replay
	ReplayCapacity
)

func (e VerifyError) Status() int {
	switch e {
	case Unauthorized:
		return http.StatusUnauthorized
	case WrongTarget, Replay:
		return http.StatusConflict
	case IncompatibleVersion:
		return http.StatusUpgradeRequired
	case ReplayCapacity:
		return http.StatusServiceUnavailable
	}
	return http.StatusUnauthorized
}

func (e VerifyError) Error() string {
	switch e {
	case Unauthorized:
		return "peer authentication failed"
	case WrongTarget:
		return "peer request targets a different node session"
	case IncompatibleVersion:
		return "peer protocol version is incompatible"
	case Replay:
		return "peer request replay rejected"
	case ReplayCapacity:
		return "peer replay cache is full"
	}
	return "peer authentication failed"
}

type Auth struct {
	key    Key
	source string
	now    func() (ms uint64, ok bool)
	random io.Reader

	used usedNonces

	names namesHolder
}

func New(key Key, source string) (*Auth, error) {
	if err := validateNodeName(source); err != nil {
		if trace.Fleet.On() {
			trace.Fleet.Event(context.Background(), "fleet.peerauth.new", trace.Outcome("invalid_source"),
				slog.String("source", source), trace.Err(err))
		}
		return nil, fmt.Errorf("invalid peer authentication source: %w", err)
	}
	return &Auth{
		key:    key,
		source: source,
		now:    processClock,
		random: rand.Reader,
		used:   usedNonces{},
		names:  namesHolder{},
	}, nil
}

func (a *Auth) UseClock(wallMs func() uint64) {
	a.now = func() (uint64, bool) { return wallMs(), true }
}

func processClock() (uint64, bool) {
	ms := fleetclock.Now().UnixMilli()
	return uint64(ms), ms >= 0
}

func validateNodeName(node string) error {
	if !peer.ValidIdentity(node) {
		return errors.New("must be a safe node name of 1 to 128 ASCII letters, numbers, dots, dashes, or underscores")
	}
	return nil
}

func (a *Auth) Source() string { return a.source }

func (a *Auth) Sign(request *http.Request, body []byte, target string) error {
	headers, err := a.SignedHeaders(request.Method, request.URL.RequestURI(), body, target)
	if err != nil {
		return err
	}
	for name, values := range headers {
		request.Header[name] = values
	}
	return nil
}

func (a *Auth) SignedHeaders(method, pathAndQuery string, body []byte, target string) (http.Header, error) {
	if err := validateNodeName(target); err != nil {
		if trace.Fleet.On() {
			a.traceSign(method, pathAndQuery, len(body), target, 0, "invalid_target", err)
		}
		return nil, fmt.Errorf("invalid peer authentication target: %w", err)
	}
	timestamp, ok := a.now()
	if !ok {
		if trace.Fleet.On() {
			a.traceSign(method, pathAndQuery, len(body), target, 0, "clock_before_epoch", nil)
		}
		return nil, fmt.Errorf("system clock is before the Unix epoch: %w", errors.New("second time provided was later than self"))
	}
	var nonce [nonceSize]byte
	if _, err := io.ReadFull(a.random, nonce[:]); err != nil {
		if trace.Fleet.On() {
			a.traceSign(method, pathAndQuery, len(body), target, timestamp, "no_nonce", err)
		}
		return nil, fmt.Errorf("draw a peer request nonce: %w", err)
	}
	if trace.Fleet.On() {
		a.traceSign(method, pathAndQuery, len(body), target, timestamp, "signed", nil)
	}
	request := canonicalRequest{
		method:       method,
		pathAndQuery: pathAndQuery,
		bodyHash:     sha256Hex(body),
		source:       a.source,
		target:       target,
		timestamp:    timestamp,
		nonce:        hex.EncodeToString(nonce[:]),
	}
	return http.Header{
		ResponseVersionHeader: {protocolVersionText},
		headerSource:          {request.source},
		headerTarget:          {request.target},
		headerTimestamp:       {strconv.FormatUint(request.timestamp, 10)},
		headerNonce:           {request.nonce},
		headerBodySha256:      {request.bodyHash},
		headerSignature:       {hex.EncodeToString(a.mac(request))},
	}, nil
}

const ClockPath = "/peer/call/clock"

func (a *Auth) VerifyClockQuestion(headers http.Header, expectedTarget string) error {
	_, err := a.open(http.MethodPost, ClockPath, headers, expectedTarget, http.NoBody, 0, true)
	return err
}

func (a *Auth) Open(method, pathAndQuery string, headers http.Header, expectedTarget string, body io.Reader, limit int64) ([]byte, error) {
	return a.open(method, pathAndQuery, headers, expectedTarget, body, limit, false)
}

type BodyError struct{ Err error }

var ErrBodyTooLarge = errors.New("request body too large")

func (e *BodyError) Error() string {
	if errors.Is(e.Err, ErrBodyTooLarge) {
		return e.Err.Error()
	}
	return "invalid body: " + e.Err.Error()
}

func (e *BodyError) Unwrap() error { return e.Err }

func (e *BodyError) Status() int {
	if errors.Is(e.Err, ErrBodyTooLarge) {
		return http.StatusRequestEntityTooLarge
	}
	return http.StatusBadRequest
}

func (a *Auth) open(method, pathAndQuery string, headers http.Header, me string, body io.Reader, limit int64, anyTime bool) (whole []byte, err error) {
	var why string
	var traceNow uint64
	if trace.Fleet.On() {
		defer func() { traceVerify(method, pathAndQuery, headers, len(whole), me, traceNow, why, err) }()
	}
	if why, traceNow, err = a.checkHead(method, pathAndQuery, headers, me, anyTime); err != nil {
		return nil, err
	}
	if body != http.NoBody && announced(headers) > limit {
		why = "body_too_large"
		return nil, &BodyError{ErrBodyTooLarge}
	}
	whole, err = io.ReadAll(io.LimitReader(body, limit+1))
	switch claimed, _ := header(headers, headerBodySha256); {
	case int64(len(whole)) > limit:
		why = "body_too_large"
		return nil, &BodyError{ErrBodyTooLarge}
	case err != nil:
		why = "body_broken_off"
		return nil, &BodyError{err}
	case claimed != sha256Hex(whole):
		why = "body_mismatch"
		return nil, Unauthorized
	}
	return whole, nil
}

func announced(headers http.Header) int64 {
	text, _ := header(headers, "Content-Length")
	length, _ := strconv.ParseInt(text, 10, 64)
	return length
}

func (a *Auth) checkHead(method, pathAndQuery string, headers http.Header, me string, anyTime bool) (why string, now uint64, err error) {
	version, ok := header(headers, ResponseVersionHeader)
	if !ok {
		return "no_version", 0, Unauthorized
	}
	if version != protocolVersionText {
		return "other_version", 0, IncompatibleVersion
	}
	source, sourceOK := header(headers, headerSource)
	target, targetOK := header(headers, headerTarget)
	if !sourceOK || !targetOK || !peer.ValidIdentity(source) || !peer.ValidIdentity(target) {
		return "bad_identity", 0, Unauthorized
	}
	timestampText, _ := header(headers, headerTimestamp)
	timestamp, ok := arith.ParseRustU64(timestampText)
	if !ok {
		return "bad_timestamp", 0, Unauthorized
	}
	now, ok = a.now()
	if !anyTime && (!ok || !peer.WithinClockWindow(now, timestamp, clockWindowMs)) {
		return "outside_clock_window", now, Unauthorized
	}
	nonceText, _ := header(headers, headerNonce)
	var nonce [nonceSize]byte
	if !decodeHex(nonce[:], nonceText) {
		return "bad_nonce", now, Unauthorized
	}
	signatureText, _ := header(headers, headerSignature)
	var signature [sha256.Size]byte
	if !decodeHex(signature[:], signatureText) {
		return "bad_signature_encoding", now, Unauthorized
	}
	bodyHash, _ := header(headers, headerBodySha256)
	expected := a.mac(canonicalRequest{
		method:       method,
		pathAndQuery: pathAndQuery,
		bodyHash:     bodyHash,
		source:       source,
		target:       target,
		timestamp:    timestamp,
		nonce:        nonceText,
	})
	if !hmac.Equal(signature[:], expected) {
		return "signature_mismatch", now, Unauthorized
	}
	if target != me {
		return "wrong_target", now, WrongTarget
	}
	return "", now, a.used.spend(nonce, now)
}

func traceVerify(method, pathAndQuery string, headers http.Header, bodyBytes int, expectedTarget string, nowMs uint64, why string, err error) {
	outcome := "accepted"
	switch {
	case err == nil:
	case why != "":
		outcome = "refused"
	case errors.Is(err, Replay):
		outcome, why = "refused", "replay"
	case errors.Is(err, ReplayCapacity):
		outcome, why = "refused", "replay_cache_full"
	default:
		outcome = "refused"
	}
	source, _ := header(headers, headerSource)
	target, _ := header(headers, headerTarget)
	version, _ := header(headers, ResponseVersionHeader)
	timestamp, _ := header(headers, headerTimestamp)
	attrs := []slog.Attr{trace.Peer(source), trace.Outcome(outcome), slog.String("reason", why),
		slog.String("method", method), slog.String("path", pathAndQuery), slog.String("target", target),
		slog.String("expected_target", expectedTarget), slog.String("version", version), slog.String("timestamp", timestamp),
		slog.Uint64("now_ms", nowMs), slog.Int("body_bytes", bodyBytes)}
	var refusal VerifyError
	if errors.As(err, &refusal) {
		attrs = append(attrs, slog.Int("status", refusal.Status()))
	}
	trace.Fleet.Event(context.Background(), "fleet.peerauth.verify", append(attrs, trace.Err(err))...)
}

func (a *Auth) traceSign(method, pathAndQuery string, bodyBytes int, target string, timestamp uint64, outcome string, err error) {
	trace.Fleet.Event(context.Background(), "fleet.peerauth.sign", trace.Peer(target), trace.Outcome(outcome),
		slog.String("source", a.source), slog.String("method", method), slog.String("path", pathAndQuery),
		slog.Uint64("timestamp", timestamp), slog.Int("body_bytes", bodyBytes), trace.Err(err))
}

const maxNonces = 1_000_000

type usedNonces struct {
	mu   sync.Mutex
	sets []nonceSet
}

type nonceSet struct {
	held        map[[nonceSize]byte]struct{}
	began, last uint64
}

func (u *usedNonces) spend(nonce [nonceSize]byte, now uint64) error {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.sets = slices.DeleteFunc(u.sets, func(set nonceSet) bool {
		return peer.ReplayEntryExpired(now, set.last, replayRetentionMs)
	})
	for _, set := range u.sets {
		if _, held := set.held[nonce]; held {
			return Replay
		}
	}
	set := u.newest(now)
	if len(set.held) >= maxNonces {
		return ReplayCapacity
	}
	set.held[nonce], set.last = struct{}{}, max(set.last, now)
	return nil
}

func (u *usedNonces) newest(now uint64) *nonceSet {
	if n := len(u.sets); n > 0 {
		set := &u.sets[n-1]
		if !peer.ReplayEntryExpired(now, set.began, replayRetentionMs) && !peer.ReplayEntryExpired(set.began, now, replayRetentionMs) {
			return set
		}
	}
	u.sets = append(u.sets, nonceSet{held: map[[nonceSize]byte]struct{}{}, began: now})
	return &u.sets[len(u.sets)-1]
}

type canonicalRequest struct {
	method       string
	pathAndQuery string
	bodyHash     string
	source       string
	target       string
	timestamp    uint64
	nonce        string
}

func (r canonicalRequest) canonical() string {
	return domain + "\n" + protocolVersionText + "\n" + r.method + "\n" + r.pathAndQuery + "\n" +
		r.bodyHash + "\n" + r.source + "\n" + r.target + "\n" +
		strconv.FormatUint(r.timestamp, 10) + "\n" + r.nonce
}

func (a *Auth) mac(request canonicalRequest) []byte {
	mac := hmac.New(sha256.New, a.key[:])
	mac.Write([]byte(request.canonical()))
	return mac.Sum(nil)
}

func ValidateResponse(headers http.Header) error {
	version, ok := header(headers, ResponseVersionHeader)
	if !ok {
		if trace.Fleet.On() {
			trace.Fleet.Event(context.Background(), "fleet.peerauth.validate_response", trace.Outcome("no_version"))
		}
		return errors.New("peer response has no protocol version")
	}
	if version != protocolVersionText {
		if trace.Fleet.On() {
			trace.Fleet.Event(context.Background(), "fleet.peerauth.validate_response", trace.Outcome("other_version"),
				slog.String("version", version), slog.String("want", protocolVersionText))
		}
		return fmt.Errorf("peer responded with incompatible protocol version %q", version)
	}
	return nil
}

func header(headers http.Header, name string) (value string, ok bool) {
	values := headers[name]
	if len(values) == 0 {
		return "", false
	}
	for i := 0; i < len(values[0]); i++ {
		if b := values[0][i]; (b < 0x20 || b > 0x7e) && b != '\t' {
			return "", false
		}
	}
	return values[0], true
}

func sha256Hex(body []byte) string {
	digest := sha256.Sum256(body)
	return hex.EncodeToString(digest[:])
}

func decodeHex(into []byte, text string) bool {
	if len(text) != 2*len(into) {
		return false
	}
	for i := range into {
		high, highOK := nibble(text[2*i])
		low, lowOK := nibble(text[2*i+1])
		if !highOK || !lowOK {
			return false
		}
		into[i] = high<<4 | low
	}
	return true
}

func nibble(b byte) (byte, bool) {
	switch {
	case b >= '0' && b <= '9':
		return b - '0', true
	case b >= 'a' && b <= 'f':
		return b - 'a' + 10, true
	}
	return 0, false
}
