package ingress

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"runtime/debug"
	"sync"

	"github.com/Cell-Objects/mitosis-go/go/internal/ingress/assets"
	"github.com/Cell-Objects/mitosis-go/go/internal/ingress/cellcall"
	"github.com/Cell-Objects/mitosis-go/go/internal/ingress/reply"
	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
	"github.com/Cell-Objects/mitosis-go/go/internal/peertunnel"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
	wshub "github.com/Cell-Objects/mitosis-go/go/internal/websockets/hub"
)

func isHealth(path string) bool {
	return path == "/.well-known/cellobjects/health" || path == "/.well-known/celld/health"
}

func (s *Server) servePublic(x *exchange) {
	if !x.settle() {
		return
	}
	if isHealth(x.path) {
		if !s.Draining() && s.ready.Load() && (s.config.AppHealthy == nil || s.config.AppHealthy(x.ctx, x.host)) && s.config.Node.Healthy(x.ctx) {
			x.sentence(http.StatusOK, reply.Fixed(`{"ok":true}`))
		} else {
			x.sentence(http.StatusServiceUnavailable, reply.Fixed(`{"ok":false}`))
		}
		return
	}
	if !s.admission.enter(x) {
		x.draining()
		return
	}
	var deployment Deployment
	if s.config.PublicDeployment != nil {
		var err error
		deployment, x.log, err = s.config.PublicDeployment(x.ctx, x.host)
		if errors.Is(err, ErrUnknownApp) {
			x.sentence(http.StatusNotFound, reply.Fixed(`{"error":"not_found"}`))
			return
		}
		if err != nil {
			x.fault(http.StatusServiceUnavailable, reply.Fixed("assigned deployment unavailable"), err)
			return
		}
	} else {
		deployment = s.config.Deployment()
	}
	if deployment == nil {
		x.sentence(http.StatusNotFound, reply.Fixed(`{"error":"not_found"}`))
		return
	}
	release := sync.OnceFunc(deployment.Release)
	defer release()
	resolver, upgrade := deployment.Assets(), wshub.IsUpgrade(x.header)
	if resolver != nil && (resolver.AssetOnly() || !upgrade) {
		response, found, err := outcome.Get(resolver.Visit(x.r.Method, x.path, x.query, x.header))
		switch {
		case err != nil:
			x.assetFailed(err)
			return
		case found:
			x.asset(response)
			return
		}
	}
	if upgrade {
		s.serveWebSocket(x, deployment, release)
		return
	}
	x.body.lowerUpload(deployment.UploadSilence())
	body, ok := x.payload()
	if !ok {
		return
	}
	if body.Stream != nil {
		place, ok := x.takePlace(deployment.Uploads())
		if !ok {
			return
		}
		defer place.End()
	}
	response, err := deployment.Fetch(x.ctx, x.request(body))
	if err != nil {
		x.workerError(err)
		return
	}
	if !x.body.leaveLine() {
		x.reject(response, "the request gave way to others")
		x.tooSlow()
		return
	}
	x.response(response)
}

func (x *exchange) draining() {
	x.w.Header()["Retry-After"] = []string{"1"}
	x.closing = true
	x.sentence(http.StatusServiceUnavailable, reply.Fixed(`{"ok":false,"draining":true}`))
}

func (x *exchange) request(body peertunnel.Body) *Request {
	return &Request{
		Number: x.number(), Method: x.r.Method, URL: x.url, Header: x.header, Body: body, Held: x.held,
	}
}

func (x *exchange) silentUpload() {
	x.sentence(http.StatusRequestTimeout, reply.Fixed("the upload brought nothing for").Lasting(x.body.uploadLimit()))
}

func (x *exchange) tooSlow() {
	x.sentence(http.StatusRequestTimeout, reply.Fixed("the upload came too slowly while others needed its room; try again later"))
}

func (x *exchange) workerError(err error) {
	x.traceWorkerError(err)
	var refused *RefusedError
	switch {
	case silent(context.Cause(x.ctx)):
		x.silentUpload()
	case gaveWay(context.Cause(x.ctx)):
		x.tooSlow()
	case errors.Is(err, cellcall.ErrShutdown):
		x.draining()
	case errors.Is(err, peertunnel.ErrBodyTooLarge):
		x.sentence(http.StatusRequestEntityTooLarge, reply.Fixed("request body too large"))
	case cellcall.Overload(err):
		x.answer(cellcall.Overloaded())
	case errors.As(err, &refused):
		x.w.Header()["Retry-After"] = []string{"1"}
		x.refuse(http.StatusServiceUnavailable, reply.Fixed("Worker refused: this node has no room, try again"), "Worker refused: "+err.Error())
	default:
		x.fault(http.StatusInternalServerError, reply.Fixed("Worker failed"), err)
	}
}

func (x *exchange) assetFailed(err error) {
	x.number().In(x.log).Error("asset response failed", "path", x.pathInLog(), logline.Error(err))
	x.fault(http.StatusBadGateway, reply.Fixed("Active deployment asset is unavailable"), err)
}

func (x *exchange) asset(response *assets.Response) {
	body := peertunnel.Body{}
	if response.Body != nil {
		body = peertunnel.Body{Stream: response.Body, Length: response.Length}
	}
	x.send(response.Status, response.Header, body)
}

func (s *Server) serveWebSocket(x *exchange, deployment Deployment, release func()) {
	if status, refusal := wshub.CheckHandshake(x.r); status != 0 {
		x.traceHandshake("refused", refusal.String())
		x.sentence(status, refusal)
		return
	}
	if !s.startSocket() {
		x.traceHandshake("refused", "as many WebSockets as the node may hold")
		x.tooMany(reply.Fixed("this node holds as many WebSockets as it may; try again later"))
		return
	}
	var carry func()
	defer func() {
		if carry == nil {
			s.endSocket()
		}
	}()
	if carry = s.handshake(x, deployment); carry == nil {
		return
	}
	release()
	s.running.Add(1)
	x.kept = true
	cancel, log := x.cancel, x.log
	go func() {
		defer s.running.Add(-1)
		defer s.endSocket()
		defer cancel(nil)
		defer contain(log)
		carry()
	}()
}

func contain(log *slog.Logger) {
	if reason := recover(); reason != nil {
		log.Error("a WebSocket ended with a panic", "event", "websocket_panic", "reason", fmt.Sprint(reason), "stack", string(debug.Stack()))
	}
}

func (s *Server) handshake(x *exchange, deployment Deployment) (carry func()) {
	response, err := deployment.Fetch(x.ctx, x.request(peertunnel.Body{}))
	if err != nil {
		x.workerError(err)
		return nil
	}
	if response.WebSocket == nil && response.Upgraded == nil {
		x.traceHandshake("answered", "the Worker answered without a socket")
		x.response(response)
		return nil
	}
	if response.Status != http.StatusSwitchingProtocols {
		x.traceHandshake("rejected", "unsupported WebSocket route")
		x.reject(response, "unsupported WebSocket route")
		x.fault(http.StatusBadGateway, reply.Fixed("unsupported WebSocket route"), fmt.Errorf("the Worker answered with a WebSocket and the status %d", response.Status))
		return nil
	}
	for name, values := range response.Header {
		for _, value := range values {
			if wshub.ForwardsHeader(name) && (!reply.ValidName(name) || !reply.ValidValue(value)) {
				x.traceHandshake("rejected", "invalid WebSocket response header: "+name)
				x.reject(response, "invalid WebSocket response header: "+name)
				x.fault(http.StatusBadGateway, reply.Fixed("invalid WebSocket response header"), headerError(name))
				return nil
			}
		}
	}
	x.admit()
	conn, err := wshub.Upgrade(x.w, x.r, response.Header)
	if err != nil {
		x.traceHandshake("rejected", err.Error())
		x.reject(response, err.Error())
		x.cut(err)
		return nil
	}
	if owner := response.Upgraded; owner != nil {
		x.traceHandshake("spliced", "a socket of another node")
		return func() { s.splices.Run(conn, owner) }
	}
	socket := *response.WebSocket
	x.traceHandshake("accepted", socket.Cell)
	return func() { s.config.Sockets.Serve(s.ctx, socket, conn) }
}
