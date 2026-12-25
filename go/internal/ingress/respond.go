package ingress

import (
	"context"
	"errors"
	"io"
	"net/http"

	"github.com/Cell-Objects/mitosis-go/go/internal/ingress/cellcall"
	"github.com/Cell-Objects/mitosis-go/go/internal/ingress/reply"
	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
	"github.com/Cell-Objects/mitosis-go/go/internal/peertunnel"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
)

const copyBuffer = 64 << 10

func (x *exchange) text(status int, body string) {
	if x.ctx.Err() != nil && errors.Is(context.Cause(x.ctx), cellcall.ErrDisconnected) {
		panic(http.ErrAbortHandler)
	}
	x.beforeHead()
	x.traceReply(status, body)
	reply.Write(x.w, status, body)
}

func (x *exchange) headTooLarge() {
	x.traceRefused("too_many_headers")
	x.closing = true
	x.beforeHead()
	x.w.Header()["Content-Length"] = []string{"0"}
	x.w.WriteHeader(http.StatusRequestHeaderFieldsTooLarge)
}

func (x *exchange) beforeHead() {
	x.headed.Store(true)
	x.body.Moved()
	x.admit()
	if x.closing || x.server.Draining() || !x.body.complete() && x.r.ProtoMajor == 1 {
		x.w.Header()["Connection"] = []string{"close"}
	}
}

func (x *exchange) answer(answer *peertunnel.Answer) {
	x.send(answer.Status, answer.Header, answer.Body)
}

func (x *exchange) response(response *cellcall.Response) {
	if response.WebSocket != nil || response.Upgraded != nil {
		failure := cellcall.ErrWithoutUpgrade()
		x.reject(response, failure.Error())
		x.text(http.StatusInternalServerError, "Worker failed: "+failure.Error())
		return
	}
	header, ok := response.Forwarded(x.r.Method == http.MethodHead)
	if !ok {
		response.Close()
		x.text(http.StatusInternalServerError, "invalid Worker status")
		return
	}
	for name, values := range header {
		for _, value := range values {
			if !reply.ValidName(name) || !reply.ValidValue(value) {
				response.Close()
				x.text(http.StatusInternalServerError, "invalid Worker headers")
				return
			}
		}
	}
	x.send(response.Status, header, response.Body)
}

func (x *exchange) reject(response *cellcall.Response, reason string) {
	response.Close()
	if response.WebSocket != nil {
		x.server.config.Sockets.Reject(x.ctx, *response.WebSocket, reason)
	}
}

func (x *exchange) send(status int, header http.Header, body peertunnel.Body) {
	if body.Stream != nil {
		defer func() { _ = body.Stream.Close() }()
	}
	if x.ctx.Err() != nil && errors.Is(context.Cause(x.ctx), cellcall.ErrDisconnected) {
		panic(http.ErrAbortHandler)
	}
	out := x.w.Header()
	for name, values := range header {
		out[name] = values
	}
	if len(out["Content-Type"]) == 0 {
		out["Content-Type"] = nil
	}
	length := body.Length
	if body.Stream == nil {
		length = int64(len(body.Bytes))
	}
	bodiless := !reply.BodyAllowed(x.r.Method, status)
	if !bodiless && length >= 0 {
		contentLength(out, length)
	}
	x.beforeHead()
	x.w.WriteHeader(status)
	if bodiless {
		return
	}
	if body.Stream == nil {
		if _, err := x.w.Write(body.Bytes); err != nil {
			x.cut(x.departure())
		}
		return
	}
	if err := x.control.Flush(); err != nil {
		x.cut(x.departure())
	}
	defer context.AfterFunc(x.ctx, func() { _ = body.Stream.Close() })()
	x.copy(body.Stream, length)
}

func (x *exchange) copy(from io.Reader, length int64) {
	buffer := make([]byte, copyBuffer)
	sent := int64(0)
	for {
		n, readErr := from.Read(buffer)
		if x.ctx.Err() != nil {
			x.cut(context.Cause(x.ctx))
		}
		if n > 0 {
			if sent += int64(n); length >= 0 && sent > length {
				x.broken("the body is longer than its declared length", nil)
			}
			_, err := x.w.Write(buffer[:n])
			if err == nil {
				err = x.control.Flush()
			}
			if err != nil {
				x.cut(x.departure())
			}
		}
		if outcome.Ended(readErr) {
			if length >= 0 && sent != length {
				x.broken("the body is shorter than its declared length", nil)
			}
			return
		}
		if readErr != nil {
			x.broken("the producer failed", readErr)
		}
	}
}

func (x *exchange) cut(cause error) {
	x.cancel(cause)
	panic(http.ErrAbortHandler)
}

func (x *exchange) broken(why string, err error) {
	x.server.config.Log.Warn("cut a response that could not be finished", "event", "response_cut",
		"path", x.path, "reason", why, logline.Error(err))
	x.cut(errors.New(why))
}
