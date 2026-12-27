package ingress

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"unicode/utf8"

	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/peerauth"
	"github.com/Cell-Objects/mitosis-go/go/internal/ingress/cellcall"
	"github.com/Cell-Objects/mitosis-go/go/internal/peertunnel"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/cellscope"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/protocol"
)

func (x *exchange) markPeer() {
	x.w.Header()[peerauth.ResponseVersionHeader] = []string{fmt.Sprint(peerauth.ProtocolVersion)}
}

func (s *Server) verified(x *exchange, what string, limit int64) (body []byte, ok bool) {
	body, err := s.config.Verifier.Open(x.r.Method, x.r.RequestURI, x.header, s.config.Verifier.Source(), demanded{x.body}, limit)
	x.opened = peerauth.Signed(err)
	if err == nil {
		return body, true
	}
	if broken := (*peerauth.BodyError)(nil); errors.As(err, &broken) {
		x.refuseBody(what, broken.Err)
		return nil, false
	}
	x.traceRefused("peer signature: " + err.Error())
	status := http.StatusUnauthorized
	if refusal := peerauth.VerifyError(0); errors.As(err, &refusal) {
		status = refusal.Status()
		if refusal == peerauth.WrongTarget {
			x.w.Header().Set(peertunnel.StaleRouteHeader, peertunnel.StaleRouteValue)
		}
	}
	x.coded(status, peerauth.CodeOf(err), err.Error())
	return nil, false
}

func (s *Server) meant(x *exchange) bool {
	names, err := s.config.Verifier.VerifyNames(x.header)
	if err != nil {
		x.traceRefused("peer names: " + err.Error())
		x.text(http.StatusUnauthorized, "unauthorized")
		return false
	}
	here, want := s.config.Verifier.Names(), names.Target
	var other string
	switch {
	case here.IsZero():
	case !want.Place.IsZero() && want.Place != here.Place:
		other = "place " + want.Place.String()
	case !want.Run.IsZero() && want.Run != here.Run:
		other = "run " + want.Run.String()
	}
	if other == "" {
		return true
	}
	x.coded(http.StatusConflict, peerauth.CodeNotMe, fmt.Sprintf("not me: the request means %s; this node %s is %s",
		other, s.config.Verifier.Source(), here))
	return false
}

func (s *Server) peerProbe(x *exchange) {
	x.markPeer()
	if _, ok := s.verified(x, "probe", maxControlBody); !ok {
		return
	}
	if x.r.Method != http.MethodGet {
		x.text(http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	values := x.header.Values(protocol.ProbeChallengeHeader)
	if len(values) == 0 || !visibleASCII(values[0]) {
		x.text(http.StatusBadRequest, "missing probe challenge")
		return
	}
	challenge := values[0]
	proof, err := s.config.Node.Probe(challenge)
	if err != nil {
		x.text(http.StatusBadRequest, "invalid probe challenge")
		return
	}
	x.text(http.StatusOK, string(proof))
}

func (s *Server) peerHandoff(x *exchange) {
	x.markPeer()
	if s.Draining() {
		x.text(http.StatusServiceUnavailable, `{"ok":false,"draining":true}`)
		return
	}
	body, ok := s.verified(x, "handoff", maxControlBody)
	if !ok {
		return
	}
	if x.r.Method != http.MethodPost {
		x.text(http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	var request protocol.HandoffRequest
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&request); err != nil || decoder.More() {
		x.text(http.StatusBadRequest, fmt.Sprintf("invalid handoff JSON: %v", err))
		return
	}
	if !cellscope.ValidCellScope(request.Cell) || request.ReleasedEpoch == 0 {
		x.text(http.StatusBadRequest, "invalid handoff cell or epoch")
		return
	}
	result := s.config.Node.AcceptHandoff(x.ctx, request.Cell, request.ReleasedEpoch)
	status := http.StatusConflict
	switch {
	case result.Accepted && result.Owner.Epoch > request.ReleasedEpoch:
		status = http.StatusOK
	case result.Accepted || result.Owner == (cellcall.Route{}):
		x.text(http.StatusServiceUnavailable, "handoff capacity unavailable")
		return
	}
	x.json(status, protocol.HandoffResponse{
		Node: result.Owner.Node, Addr: result.Owner.Addr, Epoch: result.Owner.Epoch,
		PeerProtocol: result.Owner.Protocol, Published: result.Accepted,
	})
}

func (s *Server) peerAlarmNote(x *exchange) {
	x.markPeer()
	if s.Draining() {
		x.text(http.StatusServiceUnavailable, `{"ok":false,"draining":true}`)
		return
	}
	body, ok := s.verified(x, "alarm note", maxControlBody)
	if !ok || !s.meant(x) {
		return
	}
	if x.r.Method != http.MethodPost {
		x.text(http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	var request protocol.AlarmNoteRequest
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&request); err != nil || decoder.More() || !cellscope.ValidCellScope(request.Cell) {
		x.text(http.StatusBadRequest, fmt.Sprintf("invalid alarm note: %v", err))
		return
	}
	if err := s.config.Node.TakeAlarmNote(x.ctx, request.Cell, request.AtMs); err != nil {
		x.text(http.StatusServiceUnavailable, fmt.Sprintf("the note was not written: %v", err))
		return
	}
	x.text(http.StatusOK, `{"ok":true}`)
}

func (s *Server) peerAbort(x *exchange, rest string) {
	x.markPeer()
	if _, ok := s.verified(x, "abort", maxControlBody); !ok {
		return
	}
	if x.r.Method != http.MethodPost {
		x.text(http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	slash := strings.LastIndexByte(rest, '/')
	if slash < 0 {
		x.text(http.StatusBadRequest, "invalid abort target")
		return
	}
	scope, err := url.PathUnescape(rest[:slash])
	if err != nil || !utf8.ValidString(scope) {
		x.text(http.StatusBadRequest, "invalid abort scope")
		return
	}
	if !cellscope.ValidCellScope(scope) {
		x.malformedScope()
		return
	}
	id, ok := peertunnel.ParseRequestID(rest[slash+1:])
	if !ok {
		x.text(http.StatusBadRequest, "invalid request id")
		return
	}
	s.config.Aborts.Abort(scope, id, cellcall.AbortCause(x.query))
	x.beforeHead()
	x.sign(http.StatusNoContent, peerauth.NoCode, nil)
	x.w.WriteHeader(http.StatusNoContent)
}

func (s *Server) peerLog(x *exchange) {
	r := x.passThrough()
	if x.path != "/peer/log/stream" {
		r.Body = demanded{x.body}
	}
	s.config.NodeLog.ServeHTTP(x.w, r)
}

func visibleASCII(value string) bool {
	for i := range len(value) {
		if c := value[i]; (c < 0x20 || c > 0x7e) && c != '\t' {
			return false
		}
	}
	return true
}
