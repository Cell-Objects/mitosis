package ingress

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"strings"

	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/peerauth"
	"github.com/Cell-Objects/mitosis-go/go/internal/ingress/cellcall"
	"github.com/Cell-Objects/mitosis-go/go/internal/ingress/reply"
	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
	"github.com/Cell-Objects/mitosis-go/go/internal/peertunnel"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
)

const (
	quietBuffer = 4 << 10
	copyBuffer  = 64 << 10
)

func (x *exchange) sign(status int, code peerauth.Code, body []byte) {
	if x.opened {
		maps.Copy(x.w.Header(), x.server.config.Verifier.SignAnswer(x.header, x.r.Method, x.r.RequestURI, status, code, body))
	}
}

func (x *exchange) sentence(status int, sentence reply.Text) {
	x.refuse(status, sentence, sentence.String())
}

func (x *exchange) text(status int, words string) { x.coded(status, peerauth.NoCode, words) }

func (x *exchange) coded(status int, code peerauth.Code, words string) {
	x.short(status, code, reply.Fixed("this answer is not for a visitor"), words)
}

func (x *exchange) refuse(status int, sentence reply.Text, words string) {
	x.short(status, peerauth.NoCode, sentence, words)
}

func (x *exchange) short(status int, code peerauth.Code, sentence reply.Text, words string) {
	x.endIfGone()
	x.beforeHead()
	x.traceReply(status, words)
	if x.candid {
		x.sign(status, code, []byte(words))
		reply.WriteWords(x.w, status, words)
		return
	}
	reply.Write(x.w, status, sentence)
}

func (x *exchange) endIfGone() {
	if x.ctx.Err() != nil && errors.Is(context.Cause(x.ctx), cellcall.ErrDisconnected) {
		panic(http.ErrAbortHandler)
	}
}

func (x *exchange) fault(status int, sentence reply.Text, err error) {
	x.endIfGone()
	number := x.number()
	if !number.logged {
		number.In(x.log).Warn("a request failed", "event", "request_failed", logline.Error(err))
	}
	x.refuse(status, sentence.Numbered(number.id.Hi, number.id.Lo), sentence.String()+": "+err.Error())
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
	x.body.leaveLine()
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
		x.fault(http.StatusInternalServerError, reply.Fixed("Worker failed"), failure)
		return
	}
	header, ok := response.Forwarded(x.r.Method == http.MethodHead)
	if !ok {
		response.Close()
		x.fault(http.StatusInternalServerError, reply.Fixed("invalid Worker status"), fmt.Errorf("the Worker answered with the status %d", response.Status))
		return
	}
	for name, values := range header {
		for _, value := range values {
			if !reply.ValidName(name) || !reply.ValidValue(value) {
				response.Close()
				x.fault(http.StatusInternalServerError, reply.Fixed("invalid Worker headers"), headerError(name))
				return
			}
		}
	}
	x.send(response.Status, header, response.Body)
}

func headerError(name string) error {
	return fmt.Errorf("the Worker's header %q has a character that no header may have", name)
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
	x.endIfGone()
	if x.held != nil && cellcall.Full(status, header) {
		status = http.StatusTooManyRequests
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
	signed := body.Bytes
	if bodiless {
		signed = nil
	}
	x.sign(status, peerauth.NoCode, signed)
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
	buffer := make([]byte, quietBuffer)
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
			if n == len(buffer) && n < copyBuffer {
				buffer = make([]byte, copyBuffer)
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
	x.log.Warn("cut a response that could not be finished", "event", "response_cut",
		"path", x.pathInLog(), "reason", why, logline.Error(err))
	x.cut(errors.New(why))
}

func (x *exchange) pathInLog() string {
	const most = 2 << 10
	if len(x.path) <= most {
		return x.path
	}
	return strings.ToValidUTF8(x.path[:most], "") + "\u2026"
}
