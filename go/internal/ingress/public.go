package ingress

import (
	"context"
	"errors"
	"net"
	"net/http"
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
	if tooManyHeaders(x.header) {
		x.headTooLarge()
		return
	}
	if isHealth(x.path) {
		if !s.Draining() && s.ready.Load() && (s.config.AppHealthy == nil || s.config.AppHealthy(x.ctx, x.r.Host)) && s.config.Node.Healthy(x.ctx) {
			x.text(http.StatusOK, `{"ok":true}`)
		} else {
			x.text(http.StatusServiceUnavailable, `{"ok":false}`)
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
		deployment, err = s.config.PublicDeployment(x.ctx, x.r.Host)
		if errors.Is(err, ErrUnknownApp) {
			x.text(http.StatusNotFound, `{"error":"not_found"}`)
			return
		}
		if err != nil {
			x.text(http.StatusServiceUnavailable, err.Error())
			return
		}
	} else {
		deployment = s.config.Deployment()
	}
	if deployment == nil {
		x.text(http.StatusNotFound, `{"error":"not_found"}`)
		return
	}
	release := sync.OnceFunc(deployment.Release)
	defer release()
	if resolver := deployment.Assets(); resolver != nil && resolver.AssetOnly() {
		s.serveFiles(x, resolver)
		return
	}
	if wshub.IsUpgrade(x.header) {
		s.serveWebSocket(x, deployment, release)
		return
	}
	if (x.r.Method == http.MethodGet || x.r.Method == http.MethodHead) && s.serveAsset(x, deployment) {
		return
	}
	x.body.lowerUpload(deployment.UploadSilence())
	body, ok := x.payload()
	if !ok {
		return
	}
	response, err := deployment.Fetch(x.ctx, x.request(body))
	if err != nil {
		x.workerError(err)
		return
	}
	x.response(response)
}

func (x *exchange) draining() {
	x.w.Header()["Retry-After"] = []string{"1"}
	x.closing = true
	x.text(http.StatusServiceUnavailable, `{"ok":false,"draining":true}`)
}

func (x *exchange) request(body peertunnel.Body) *Request {
	return &Request{
		RequestID: x.server.config.RequestID(), Method: x.r.Method, URL: x.url(), Header: x.header, Body: body,
	}
}

func (x *exchange) silentUpload() {
	x.text(http.StatusRequestTimeout, "the upload brought nothing for "+x.body.uploadLimit().String())
}

func (x *exchange) workerError(err error) {
	x.traceWorkerError(err)
	var refused *RefusedError
	switch {
	case silent(context.Cause(x.ctx)):
		x.silentUpload()
	case errors.Is(err, cellcall.ErrShutdown):
		x.draining()
	case errors.Is(err, peertunnel.ErrBodyTooLarge):
		x.text(http.StatusRequestEntityTooLarge, "request body too large")
	case cellcall.Overload(err):
		x.answer(cellcall.Overloaded())
	case errors.As(err, &refused):
		x.text(http.StatusServiceUnavailable, "Worker refused: "+err.Error())
	default:
		x.text(http.StatusInternalServerError, "Worker failed: "+err.Error())
	}
}

func (s *Server) serveAsset(x *exchange, deployment Deployment) bool {
	resolver := deployment.Assets()
	if resolver == nil || resolver.WorkerFirst(x.path) {
		return false
	}
	response, err := outcome.Pointer(resolver.Ingress(x.path, x.query, x.r.Method == http.MethodHead, x.header))
	if err != nil {
		x.assetFailed(err)
		return true
	}
	if response == nil {
		return false
	}
	x.asset(response)
	return true
}

func (s *Server) serveFiles(x *exchange, resolver *assets.Resolver) {
	reads := x.r.Method == http.MethodGet || x.r.Method == http.MethodHead
	response, err := outcome.Pointer(resolver.Ingress(x.path, x.query, x.r.Method != http.MethodGet, x.header))
	switch {
	case err != nil:
		x.assetFailed(err)
	case response == nil, !reads && response.Status == http.StatusNotFound:
		x.text(http.StatusNotFound, "Not found")
	case !reads && len(response.Header["Location"]) == 0:
		x.w.Header()["Allow"] = []string{"GET, HEAD"}
		x.text(http.StatusMethodNotAllowed, "Method not allowed")
	default:
		x.asset(response)
	}
}

func (x *exchange) assetFailed(err error) {
	x.server.config.Log.Error("asset response failed", "path", x.path, logline.Error(err))
	x.text(http.StatusBadGateway, "Active deployment asset is unavailable")
}

func (x *exchange) asset(response *assets.Response) {
	body := peertunnel.Body{}
	if response.Body != nil {
		body = peertunnel.Body{Stream: response.Body, Length: response.Length}
	}
	x.send(response.Status, response.Header, body)
}

func (s *Server) serveWebSocket(x *exchange, deployment Deployment, release func()) {
	if status, err := wshub.CheckHandshake(x.r.Method, x.header); err != nil {
		x.traceHandshake("refused", err.Error())
		x.text(status, "ws upgrade: "+err.Error())
		return
	}
	data, err := x.collect(s.config.MaxBody)
	if err != nil {
		x.refuseBody("request", err)
		return
	}
	response, err := deployment.Fetch(x.ctx, x.request(peertunnel.Body{Bytes: data}))
	if err != nil {
		x.text(http.StatusInternalServerError, "Worker failed: "+err.Error())
		return
	}
	if response.WebSocket == nil && response.Upgraded == nil {
		x.traceHandshake("answered", "the Worker answered without a socket")
		x.response(response)
		return
	}
	if response.Status != http.StatusSwitchingProtocols {
		x.traceHandshake("rejected", "unsupported WebSocket route")
		x.reject(response, "unsupported WebSocket route")
		x.text(http.StatusBadGateway, "unsupported WebSocket route")
		return
	}
	for name, values := range response.Header {
		for _, value := range values {
			if wshub.ForwardsHeader(name) && (!reply.ValidName(name) || !reply.ValidValue(value)) {
				x.traceHandshake("rejected", "invalid WebSocket response header: "+name)
				x.reject(response, "invalid WebSocket response header: "+name)
				x.text(http.StatusBadGateway, "invalid WebSocket response header")
				return
			}
		}
	}
	x.admit()
	conn, err := wshub.Upgrade(x.w, x.r, response.Header)
	if err != nil {
		x.reject(response, err.Error())
		x.text(http.StatusBadRequest, "ws upgrade: "+err.Error())
		return
	}
	release()
	if response.Upgraded != nil {
		x.traceHandshake("spliced", "a socket of another node")
		s.splice(conn, response.Upgraded)
		return
	}
	x.traceHandshake("accepted", response.WebSocket.Cell)
	s.config.Sockets.Serve(s.ctx, *response.WebSocket, conn)
}

func (s *Server) splice(client, owner net.Conn) {
	s.splices.Run(client, owner)
}
