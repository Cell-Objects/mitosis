package ingress

import (
	"bytes"
	"encoding/json"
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
	body, err := x.collect(limit)
	if err != nil {
		x.refuseBody(what, err)
		return nil, false
	}
	if err := s.config.Verifier.Verify(x.r.Method, x.r.RequestURI, x.header, body, s.config.Verifier.Source()); err != nil {
		x.traceRefused("peer signature: " + err.Error())
		x.beforeHead()
		peertunnel.Deny(x.w, err)
		return nil, false
	}
	return body, true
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
	s.signedText(x, http.StatusConflict, peerauth.CodeNotMe, fmt.Sprintf("not me: the request means %s; this node %s is %s",
		other, s.config.Verifier.Source(), here))
	return false
}

func (s *Server) signedText(x *exchange, status int, code peerauth.Code, body string) {
	for name, values := range s.config.Verifier.SignAnswer(x.header, x.r.Method, x.r.RequestURI, status, code, []byte(body)) {
		x.w.Header()[name] = values
	}
	x.text(status, body)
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
	if request.Cell == "" || request.ReleasedEpoch == 0 {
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
		s.signedText(x, http.StatusMethodNotAllowed, peerauth.NoCode, "method not allowed")
		return
	}
	var request protocol.AlarmNoteRequest
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&request); err != nil || decoder.More() || !cellscope.ValidCellScope(request.Cell) {
		s.signedText(x, http.StatusBadRequest, peerauth.NoCode, fmt.Sprintf("invalid alarm note: %v", err))
		return
	}
	if err := s.config.Node.TakeAlarmNote(x.ctx, request.Cell, request.AtMs); err != nil {
		s.signedText(x, http.StatusServiceUnavailable, peerauth.NoCode, fmt.Sprintf("the note was not written: %v", err))
		return
	}
	s.signedText(x, http.StatusOK, peerauth.NoCode, `{"ok":true}`)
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
	x.w.WriteHeader(http.StatusNoContent)
}

func (s *Server) peerLog(x *exchange) {
	s.config.NodeLog.ServeHTTP(x.w, x.passThrough())
}

func visibleASCII(value string) bool {
	for i := range len(value) {
		if c := value[i]; (c < 0x20 || c > 0x7e) && c != '\t' {
			return false
		}
	}
	return true
}
