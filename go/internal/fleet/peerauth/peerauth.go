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
	"math"
	"net/http"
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
	maxReplayEntries  = 1_000_000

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

	mu     sync.Mutex
	seen   map[[nonceSize]byte]uint64
	oldest uint64
	checks uint64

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
		mu:     sync.Mutex{},
		seen:   make(map[[nonceSize]byte]uint64),
		oldest: math.MaxUint64,
		checks: 0,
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
	return a.verify(http.MethodPost, ClockPath, headers, nil, expectedTarget, true)
}

func (a *Auth) Verify(method, pathAndQuery string, headers http.Header, body []byte, expectedTarget string) error {
	return a.verify(method, pathAndQuery, headers, body, expectedTarget, false)
}

func (a *Auth) verify(method, pathAndQuery string, headers http.Header, body []byte, expectedTarget string, anyTime bool) (err error) {
	var why string
	var traceNow uint64
	if trace.Fleet.On() {
		defer func() { traceVerify(method, pathAndQuery, headers, len(body), expectedTarget, traceNow, why, err) }()
	}
	version, ok := header(headers, ResponseVersionHeader)
	if !ok {
		why = "no_version"
		return Unauthorized
	}
	if version != protocolVersionText {
		why = "other_version"
		return IncompatibleVersion
	}
	source, sourceOK := header(headers, headerSource)
	target, targetOK := header(headers, headerTarget)
	if !sourceOK || !targetOK || !peer.ValidIdentity(source) || !peer.ValidIdentity(target) {
		why = "bad_identity"
		return Unauthorized
	}
	timestampText, _ := header(headers, headerTimestamp)
	timestamp, ok := arith.ParseRustU64(timestampText)
	if !ok {
		why = "bad_timestamp"
		return Unauthorized
	}
	now, ok := a.now()
	traceNow = now
	if !anyTime && (!ok || !peer.WithinClockWindow(now, timestamp, clockWindowMs)) {
		why = "outside_clock_window"
		return Unauthorized
	}
	nonceText, _ := header(headers, headerNonce)
	var nonce [nonceSize]byte
	if !decodeHex(nonce[:], nonceText) {
		why = "bad_nonce"
		return Unauthorized
	}
	bodyHash := sha256Hex(body)
	if claimed, _ := header(headers, headerBodySha256); claimed != bodyHash {
		why = "body_mismatch"
		return Unauthorized
	}
	signatureText, _ := header(headers, headerSignature)
	var signature [sha256.Size]byte
	if !decodeHex(signature[:], signatureText) {
		why = "bad_signature_encoding"
		return Unauthorized
	}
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
		why = "signature_mismatch"
		return Unauthorized
	}
	if target != expectedTarget {
		why = "wrong_target"
		return WrongTarget
	}
	return a.spend(nonce, now)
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

func (a *Auth) spend(nonce [nonceSize]byte, now uint64) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.checks = arith.SatAddU64(a.checks, 1)
	if (a.checks%1024 == 0 || len(a.seen) >= maxReplayEntries) &&
		peer.ReplayEntryExpired(now, a.oldest, replayRetentionMs) {
		a.oldest = math.MaxUint64
		for held, seenMs := range a.seen {
			if peer.ReplayEntryExpired(now, seenMs, replayRetentionMs) {
				delete(a.seen, held)
			} else {
				a.oldest = min(a.oldest, seenMs)
			}
		}
	}
	if _, held := a.seen[nonce]; held {
		return Replay
	}
	if len(a.seen) >= maxReplayEntries {
		return ReplayCapacity
	}
	a.seen[nonce] = now
	a.oldest = min(a.oldest, now)
	return nil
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
