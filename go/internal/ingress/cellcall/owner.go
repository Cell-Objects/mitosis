package cellcall

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"

	"github.com/Cell-Objects/mitosis-go/go/internal/ingress/reply"
	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
	"github.com/Cell-Objects/mitosis-go/go/internal/peertunnel"
	wshub "github.com/Cell-Objects/mitosis-go/go/internal/websockets/hub"
	wstunnel "github.com/Cell-Objects/mitosis-go/go/internal/websockets/tunnel"
)

const overloadHeader = "X-Cellobjects-Overload"

type Owner struct {
	Router  Router            `required:"runs the calls of other nodes"`
	Sockets Sockets           `required:"releases a WebSocket that no client gets"`
	Splices *wstunnel.Splices `optional:"a passed-on socket's splice lasts until the tunnel's stop cuts it"`
	Log     *slog.Logger      `required:"has the words of a handler's error that the caller's node does not get"`
}

var _ peertunnel.Owner = (*Owner)(nil)

func stale(text string) *peertunnel.Answer {
	answer := peertunnel.Text(http.StatusConflict, text)
	answer.Header.Set(peertunnel.StaleRouteHeader, peertunnel.StaleRouteValue)
	return answer
}

func notRun() *peertunnel.Answer {
	answer := stale(ErrNotRun.Error())
	answer.Header.Set(peertunnel.NotRunHeader, "1")
	return answer
}

func Full(status int, header http.Header) bool {
	return status == http.StatusServiceUnavailable && header.Get(overloadHeader) == "cell"
}

func Overloaded() *peertunnel.Answer {
	answer := peertunnel.Text(http.StatusServiceUnavailable, `{"error":"cell admission refused"}`)
	answer.Header.Set("Retry-After", "1")
	answer.Header.Set(overloadHeader, "cell")
	return answer
}

func RequestLimitReached() *Response {
	return &Response{
		Status: http.StatusServiceUnavailable,
		Header: http.Header{"Retry-After": {"1"}, overloadHeader: {"cell"}},
		Body:   peertunnel.Body{Bytes: []byte("cell request limit reached")},
	}
}

func (o *Owner) Fetch(ctx context.Context, forwarded *peertunnel.Fetch) *peertunnel.Answer {
	response, route, err := o.Router.Fetch(ctx, &Call{
		Scope: forwarded.Scope, Name: forwarded.Name, RequestID: forwarded.RequestID,
		Method: forwarded.Method, URL: forwarded.URL, Header: forwarded.Header, Body: forwarded.Body,
		Forwarded: true, CapacityHandoff: forwarded.CapacityHandoff, Visitor: forwarded.Visitor,
	})
	switch {
	case err != nil:
		return o.fetchError(forwarded.Scope, err)
	case route != nil:
		return stale("stale route")
	case response.WebSocket != nil:
		return o.upgrade(ctx, forwarded, response)
	case response.Upgraded != nil:
		return o.passOn(forwarded, response)
	}
	return plainAnswer(response, forwarded.Method == http.MethodHead)
}

func (o *Owner) fetchError(scope string, err error) *peertunnel.Answer {
	var route *RouteError
	var gate *GateError
	switch {
	case errors.As(err, &gate):
		return o.gateAnswer(scope, gate)
	case errors.As(err, &route):
		if route.Reason == CapacityExhausted {
			return stale("capacity exhausted")
		}
		return peertunnel.Text(http.StatusServiceUnavailable, route.Error())
	case errors.Is(err, ErrNotRun):
		return notRun()
	case errors.Is(err, peertunnel.ErrBodyTooLarge):
		return peertunnel.Text(http.StatusRequestEntityTooLarge, "request body too large")
	case Overload(err):
		return Overloaded()
	}
	answer := peertunnel.Text(http.StatusInternalServerError, handlerFailurePrefix+Words(err))
	answer.Header.Set(peertunnel.HandlerFailureHeader, "1")
	return answer
}

func (o *Owner) gateAnswer(scope string, gate *GateError) *peertunnel.Answer {
	if gate.Handler != nil {
		o.Log.Warn("a handler failed, and its save is not proven", "event", "cell_answer_withheld",
			"cell", scope, "verdict", gate.Verdict, logline.ErrorText(Words(gate.Handler)))
	}
	return peertunnel.Text(http.StatusInternalServerError, "durability unproven: "+gate.Verdict)
}

func plainAnswer(response *Response, head bool) *peertunnel.Answer {
	header, ok := response.Forwarded(head)
	if !ok {
		response.Close()
		return peertunnel.Text(http.StatusInternalServerError, "invalid Worker status")
	}
	dropMarks(header)
	return &peertunnel.Answer{Status: response.Status, Header: header, Body: response.Body}
}

func dropMarks(header http.Header) {
	delete(header, peertunnel.StaleRouteHeader)
	delete(header, peertunnel.NotRunHeader)
	delete(header, peertunnel.HandlerFailureHeader)
}

func (r *Response) Forwarded(head bool) (header http.Header, ok bool) {
	if r.Status < 200 || r.Status > 999 {
		return nil, false
	}
	header = make(http.Header, len(r.Header))
	for name, values := range r.Header {
		if reply.Forwards(name, head, r.Status) {
			header[http.CanonicalHeaderKey(name)] = values
		}
	}
	return header, true
}

func (o *Owner) upgrade(ctx context.Context, forwarded *peertunnel.Fetch, response *Response) *peertunnel.Answer {
	socket := *response.WebSocket
	response.Close()
	ctx = context.WithoutCancel(ctx)
	if !asksForWebSocket(forwarded.Header) {
		o.Sockets.Reject(ctx, socket, errWithoutUpgrade.Error())
		return o.fetchError(forwarded.Scope, errWithoutUpgrade)
	}
	return &peertunnel.Answer{Status: http.StatusSwitchingProtocols, Header: upgradeHeader(response), Upgrade: func(stream net.Conn) {
		conn, err := wshub.UpgradeStream(stream)
		if err != nil {
			_ = stream.Close()
			o.Sockets.Reject(ctx, socket, err.Error())
			return
		}
		o.Sockets.Serve(ctx, socket, conn)
	}}
}

func upgradeHeader(response *Response) http.Header {
	header := http.Header{}
	for name, values := range response.Header {
		if wshub.ForwardsHeader(name) {
			header[http.CanonicalHeaderKey(name)] = values
		}
	}
	dropMarks(header)
	return header
}

func (o *Owner) passOn(forwarded *peertunnel.Fetch, response *Response) *peertunnel.Answer {
	upgraded := response.Upgraded
	response.Upgraded = nil
	response.Close()
	if !asksForWebSocket(forwarded.Header) {
		_ = upgraded.Close()
		return o.fetchError(forwarded.Scope, errWithoutUpgrade)
	}
	return &peertunnel.Answer{Status: http.StatusSwitchingProtocols, Header: upgradeHeader(response), Upgrade: func(stream net.Conn) {
		if o.Splices == nil {
			wstunnel.Splice(stream, upgraded)
			return
		}
		o.Splices.Run(stream, upgraded)
	}}
}

func (o *Owner) RPC(ctx context.Context, call *peertunnel.RPC) *peertunnel.Answer {
	result, route, err := o.Router.RPC(ctx, call)
	if err != nil {
		var gate *GateError
		switch {
		case errors.As(err, &gate):
			return o.gateAnswer(call.Scope, gate)
		case errors.Is(err, ErrNotRun):
			return notRun()
		case Overload(err):
			return Overloaded()
		}
		return peertunnel.Text(http.StatusInternalServerError, "RPC failed: "+Words(err))
	}
	if route != nil {
		return stale("stale route")
	}
	contentType := "application/octet-stream"
	if call.JSON {
		contentType = "application/json"
	}
	return &peertunnel.Answer{Status: http.StatusOK, Header: http.Header{"Content-Type": {contentType}}, Body: result}
}
