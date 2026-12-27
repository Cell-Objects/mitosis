package ingress

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"strings"

	"github.com/Cell-Objects/mitosis-go/go/internal/deploy"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/peerauth"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/scope"
	"github.com/Cell-Objects/mitosis-go/go/internal/ingress/cellcall"
	"github.com/Cell-Objects/mitosis-go/go/internal/peertunnel"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/cellscope"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/protocol"
)

const (
	maxOperatorBody = 64 << 20
	maxControlBody  = 64 << 10
)

func (s *Server) serveInternal(x *exchange) {
	running := s.config.Deployment() != nil
	prefix := func(p string) (string, bool) { return strings.CutPrefix(x.path, p) }
	post := func(handle func()) {
		if x.r.Method != http.MethodPost {
			x.text(http.StatusMethodNotAllowed, "method not allowed")
			return
		}
		handle()
	}
	switch x.path {
	case protocol.ProbePath:
		s.peerProbe(x)
		return
	case protocol.HandoffPath:
		s.peerHandoff(x)
		return
	case protocol.AlarmNotePath:
		s.peerAlarmNote(x)
		return
	case "/state":
		x.text(http.StatusOK, s.config.Node.State(x.ctx))
		return
	case "/reload":
		post(func() { s.reload(x) })
		return
	case "/rebalance/pause", "/rebalance/resume":
		post(func() { s.rebalance(x, x.path == "/rebalance/pause") })
		return
	case "/shutdown":
		post(func() {
			preserve := false
			for part := range strings.SplitSeq(x.query, "&") {
				preserve = preserve || part == "handoff=preserve"
			}
			s.config.Node.Shutdown(preserve)
			x.text(http.StatusOK, `{"ok":true}`)
		})
		return
	}
	if strings.HasPrefix(x.path, peertunnel.Path) && (running || x.path == peerauth.ClockPath) {
		s.config.Tunnel.ServeHTTP(x.w, x.passThrough())
		return
	}
	if strings.HasPrefix(x.path, "/peer/log/") {
		s.peerLog(x)
		return
	}
	if rest, ok := prefix("/peer/abort/"); ok && running {
		s.peerAbort(x, rest)
		return
	}
	if scope, ok := prefix("/runtime/"); ok && running {
		s.runtime(x, scope)
		return
	}
	if id, ok := prefix("/do/"); ok && running {
		s.object(x, id)
		return
	}
	if cell, ok := prefix("/cell/"); ok {
		s.locate(x, cell)
		return
	}
	if cell, ok := prefix("/evict/"); ok {
		s.evict(x, cell)
		return
	}
	x.text(http.StatusNotFound, `{"error":"not_found"}`)
}

func (x *exchange) json(status int, value any) {
	body, err := json.Marshal(value)
	if err != nil {
		x.text(http.StatusInternalServerError, "encode the answer")
		return
	}
	x.text(status, string(body))
}

func (x *exchange) malformedScope() { x.answer(peertunnel.MalformedScope()) }

func (s *Server) reload(x *exchange) {
	var outcome Reload
	if s.config.ReloadApp != nil {
		outcome = s.config.ReloadApp(x.ctx, x.r.URL.Query().Get("app"))
	} else {
		outcome = s.config.Node.Reload(x.ctx)
	}
	ok := outcome.Outcome == "adopted" || outcome.Outcome == "unchanged"
	answer := map[string]any{"ok": ok, "outcome": outcome.Outcome}
	status := http.StatusOK
	switch outcome.Outcome {
	case "adopted":
		answer["generation"], answer["version"], answer["prefix"] = outcome.Generation, outcome.Version, outcome.Prefix
		if outcome.NewScripts != nil {
			answer["new_scripts"] = outcome.NewScripts
		}
	case "unchanged":
		answer["generation"], answer["version"] = outcome.Generation, outcome.Version
	case "failed":
		answer["version"], answer["prefix"], answer["error"] = outcome.Version, outcome.Prefix, outcome.Error
		status = http.StatusUnprocessableEntity
	default:
		answer["outcome"], answer["error"] = "unavailable", "this node has no deployment pointer to reload from"
		status = http.StatusServiceUnavailable
	}
	x.json(status, answer)
}

func (s *Server) rebalance(x *exchange, pause bool) {
	if !s.config.Node.PauseRebalance(pause) {
		x.text(http.StatusConflict, "this node publishes no lease")
		return
	}
	x.json(http.StatusOK, map[string]bool{"rebalance_paused": pause})
}

func (s *Server) runtime(x *exchange, cell string) {
	x.markPeer()
	if !cellscope.ValidCellScope(cell) {
		x.malformedScope()
		return
	}
	if scope.RuntimeClassOfCell(cell).Operator() == "" {
		x.text(http.StatusForbidden, `{"error":"only a runtime class is served on /runtime/; use /do/ for a Durable Object"}`)
		return
	}
	body, ok := s.verified(x, "operator cell", maxOperatorBody)
	if !ok || !s.meant(x) {
		return
	}
	name, ok := operatorName(x.query)
	if !ok {
		x.text(http.StatusBadRequest, `{"error":"invalid operator query"}`)
		return
	}
	s.fetchCell(x, &cellcall.Call{
		Scope: cell, Name: name, Method: http.MethodPost, URL: "http://cell/",
		Header: http.Header{"Content-Type": {"application/json"}}, Body: peertunnel.Body{Bytes: body},
	})
}

func operatorName(query string) (name string, ok bool) {
	for pair := range strings.SplitSeq(query, "&") {
		if pair == "" {
			continue
		}
		key, value, _ := strings.Cut(pair, "=")
		if formDecode(key) != "name" || name != "" || value == "" {
			return "", false
		}
		name = formDecode(value)
	}
	return name, true
}

func formDecode(text string) string {
	text = strings.ReplaceAll(text, "+", " ")
	if decoded, err := url.PathUnescape(text); err == nil {
		return strings.ToValidUTF8(decoded, "�")
	}
	return text
}

func (s *Server) object(x *exchange, id string) {
	cell, ok := s.named(x, id)
	if !ok {
		return
	}
	if class, reserved := deploy.ReservedClassOf(cell); reserved {
		x.json(http.StatusForbidden, map[string]string{
			"error": class + " is a runtime class and is not reachable over /do/; " + deploy.OperatorHint(class),
		})
		return
	}
	body, ok := x.payload()
	if !ok {
		return
	}
	s.fetchCell(x, &cellcall.Call{
		Scope: cell, Method: x.r.Method, URL: s.config.URLs.Build(x.header, x.r.RequestURI), Header: x.header, Body: body, Visitor: x.header.Get("Host"),
	})
}

func (s *Server) fetchCell(x *exchange, call *cellcall.Call) {
	call.RequestID = x.number().id
	response, err := s.config.Cells.Fetch(x.ctx, call)
	if err == nil {
		x.response(response)
		return
	}
	x.traceWorkerError(err)
	var route *cellcall.RouteError
	var gate *cellcall.GateError
	switch {
	case errors.Is(err, peertunnel.ErrBodyTooLarge):
		x.text(http.StatusRequestEntityTooLarge, "request body too large")
	case cellcall.Overload(err):
		x.answer(cellcall.Overloaded())
	case errors.As(err, &gate):
		x.json(http.StatusServiceUnavailable, map[string]string{"error": gate.Verdict})
	case errors.As(err, &route):
		x.json(http.StatusServiceUnavailable, map[string]string{"error": route.Reason})
	default:
		x.text(http.StatusServiceUnavailable, "cell Worker failed: "+cellcall.Words(err))
	}
}

func (s *Server) named(x *exchange, id string) (cell string, ok bool) {
	cell, err := s.config.Node.CellScope(id)
	switch {
	case errors.Is(err, ErrUnknownObject):
		x.json(http.StatusNotFound, map[string]string{"error": err.Error()})
	case err != nil:
		x.text(http.StatusBadRequest, err.Error())
	}
	return cell, err == nil
}

func (s *Server) locate(x *exchange, id string) {
	if !cellscope.ValidCellScope(id) {
		x.malformedScope()
		return
	}
	cell, ok := s.named(x, id)
	if !ok {
		return
	}
	local, route, err := s.config.Node.Locate(x.ctx, cell)
	var refused *cellcall.RouteError
	switch {
	case errors.As(err, &refused):
		x.json(http.StatusServiceUnavailable, map[string]string{"error": refused.Reason})
	case err != nil:
		x.json(http.StatusServiceUnavailable, map[string]string{"error": err.Error()})
	case local:
		x.json(http.StatusOK, map[string]string{"route": "local", "cell": cell})
	default:
		x.json(http.StatusTemporaryRedirect, map[string]any{
			"route": "remote", "node": route.Node, "addr": route.Addr, "epoch": route.Epoch, "peer_protocol": route.Protocol,
		})
	}
}

func (s *Server) evict(x *exchange, id string) {
	if !cellscope.ValidCellScope(id) {
		x.malformedScope()
		return
	}
	cell, ok := s.named(x, id)
	if !ok {
		return
	}
	result := s.config.Node.Evict(x.ctx, cell)
	if result.Status == http.StatusOK {
		x.text(http.StatusOK, `{"ok":true}`)
		return
	}
	x.json(result.Status, map[string]any{
		"ok": false, "error": map[string]string{"kind": result.Kind, "reason": result.Reason},
	})
}
