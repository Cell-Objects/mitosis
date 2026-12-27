package cellcall

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/peerauth"
	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
	"github.com/Cell-Objects/mitosis-go/go/internal/peertunnel"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/cellscope"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/routing"
)

const (
	capacityPause        = 25 * time.Millisecond
	maxFailureText       = 64 << 10
	maxNotRun            = 3
	handlerFailurePrefix = "cell Worker failed: "
)

type Remote interface {
	Fetch(ctx context.Context, peer peertunnel.Peer, call *peertunnel.Fetch) (answer *peertunnel.Answer, bodyTaken bool, err error)
	RPC(ctx context.Context, peer peertunnel.Peer, call *peertunnel.RPC) (answer *peertunnel.Answer, argsTaken bool, err error)
}

type Options struct {
	Router     Router   `required:"runs a call here, or says which node owns the cell"`
	Remote     Remote   `required:"carries a call to the node that owns the cell"`
	Sockets    Sockets  `required:"releases a WebSocket that no client gets"`
	Aborts     *Aborter `required:"tells the owner that the caller is gone"`
	RetryLimit time.Duration
	RequestID  func() peertunnel.RequestID `required:"names a call, so that it can be ended"`
	Log        *slog.Logger
}

type Dispatcher struct{ Options }

func (d *Dispatcher) Fetch(ctx context.Context, call *Call) (*Response, error) {
	if call.RequestID == (peertunnel.RequestID{}) {
		call.RequestID = d.RequestID()
	}
	bodyTaken := false
	defer func() {
		if !bodyTaken && call.Body.Stream != nil {
			_ = call.Body.Stream.Close()
		}
	}()
	if !cellscope.ValidCellScope(call.Scope) {
		return nil, errors.New("cell scope is malformed or exceeds the fleet storage limit")
	}
	retry := newRouteRetry(d.RetryLimit)
	for {
		if ctx.Err() != nil {
			return nil, context.Cause(ctx)
		}
		response, route, err := d.Router.Fetch(ctx, call)
		if err != nil {
			if retry.startsOver(err, call.Body.Stream != nil) {
				traceRetry(ctx, call.Scope, Route{}, err, "again: the cell here stopped it before it ran")
				continue
			}
			return nil, err
		}
		traceRoute(ctx, call.Scope, route)
		if route == nil {
			bodyTaken = true
			return d.withUpgradeOnly(ctx, call, response)
		}
		if retry.observe(*route) {
			if err := d.await(ctx, retry, call.Scope); err != nil {
				return nil, err
			}
			continue
		}
		response, bodyTaken, err = d.remote(ctx, call, *route)
		if err == nil {
			return response, nil
		}
		var handler *HandlerError
		if errors.As(err, &handler) {
			return nil, err
		}
		if again, waitErr := d.another(ctx, retry, call.Scope, "", err, bodyTaken, route.Epoch == 0); waitErr != nil {
			return nil, waitErr
		} else if !again {
			return nil, err
		}
	}
}

func (d *Dispatcher) withUpgradeOnly(ctx context.Context, call *Call, response *Response) (*Response, error) {
	if response.WebSocket == nil || asksForWebSocket(call.Header) {
		return response, nil
	}
	d.Sockets.Reject(ctx, *response.WebSocket, errWithoutUpgrade.Error())
	response.Close()
	return nil, errWithoutUpgrade
}

func (d *Dispatcher) await(ctx context.Context, retry *routeRetry, scope string) error {
	ok, err := retry.wait(ctx)
	if err != nil {
		return err
	}
	if !ok {
		return ErrStaleOwner
	}
	d.Router.Forget(ctx, scope, retry.route)
	return nil
}

func (d *Dispatcher) another(ctx context.Context, retry *routeRetry, scope, surface string, err error, bodyTaken, candidate bool) (bool, error) {
	if ctx.Err() != nil {
		return false, context.Cause(ctx)
	}
	attempt := attemptOf(err)
	if bodyTaken {
		traceRetry(ctx, scope, retry.route, err, "stop: the body was taken")
		if attempt == routing.AttemptNotOwner {
			d.Router.Forget(ctx, scope, retry.route)
		}
		return false, nil
	}
	if errors.Is(err, errCutThere) && retry.cutThere() {
		traceRetry(ctx, scope, retry.route, err, "again: its owner stopped it before it ran")
		ok, waitErr := retry.wait(ctx)
		if waitErr != nil || !ok {
			return false, waitErr
		}
		d.Router.Forget(ctx, scope, retry.route)
		return true, nil
	}
	if candidate && errors.Is(err, errRefused) {
		traceRetry(ctx, scope, retry.route, err, "again: the candidate has no room")
		d.Router.Forget(ctx, scope, retry.route)
		return true, sleep(ctx, capacityPause)
	}
	action := retry.failed(attempt)
	traceRetry(ctx, scope, retry.route, err, retryName(action))
	fields := []any{"event", "remote_route_retry", "scope", logline.Display(scope), "node", logline.Display(retry.route.Node),
		"epoch", retry.route.Epoch, "attempt", logline.Display(attemptName(attempt)), "action", logline.Display(actionName(action))}
	if surface != "" {
		fields = append(fields, "surface", surface)
	}
	d.Log.Warn("a peer attempt changed the remote route retry state", fields...)
	switch action {
	case retryStop:
		return false, nil
	case retryAfterWait:
		ok, waitErr := retry.wait(ctx)
		if waitErr != nil || !ok {
			return false, waitErr
		}
	case retryNow:
	}
	d.Router.Forget(ctx, scope, retry.route)
	return true, nil
}

var errRefused = errors.New("peer no longer owns the cell")

var errCutThere = fmt.Errorf("%w: it stopped the call before it ran", errRefused)

func refusal(answer *peertunnel.Answer) error {
	if answer.NotRun() {
		return errCutThere
	}
	return errRefused
}

func attemptOf(err error) routing.Attempt {
	if errors.Is(err, errRefused) {
		return routing.AttemptNotOwner
	}
	var call *peertunnel.CallError
	if errors.As(err, &call) {
		return call.Attempt
	}
	return routing.AttemptAmbiguous
}

func (d *Dispatcher) unreachable(scope string, route Route, err error) error {
	var timeout interface{ Timeout() bool }
	d.Log.Warn("peer owner unreachable", "scope", logline.Display(scope), "owner", logline.Display(route.Addr),
		logline.Error(err), "cause", err, "connect", attemptOf(err) == routing.AttemptNeverConnected,
		"timeout", errors.As(err, &timeout) && timeout.Timeout(), "body", errors.As(err, new(*BodyError)))
	return &UnreachableError{Scope: scope, Owner: route.Addr, Err: err}
}

func (d *Dispatcher) checkProtocol(scope string, route Route) error {
	if route.Protocol == peerauth.ProtocolVersion {
		return nil
	}
	d.Log.Warn("peer owner speaks another protocol", "scope", logline.Display(scope), "node", logline.Display(route.Node),
		"protocol", route.Protocol, "ours", peerauth.ProtocolVersion)
	return errors.New("the owner's node speaks an incompatible protocol")
}

func (d *Dispatcher) remote(ctx context.Context, call *Call, route Route) (response *Response, bodyTaken bool, err error) {
	if err := d.checkProtocol(call.Scope, route); err != nil {
		return nil, false, err
	}
	peer := peertunnel.Peer{Node: route.Node, Addr: route.Addr}
	abort := d.Aborts.arm(ctx, peer, call.Scope, call.RequestID)
	answer, bodyTaken, err := d.Remote.Fetch(ctx, peer, &peertunnel.Fetch{
		Scope: call.Scope, Name: call.Name, RequestID: call.RequestID, CapacityHandoff: route.Epoch == 0,
		Method: call.Method, URL: call.URL, Header: call.Header, Body: call.Body, Visitor: call.Visitor,
	})
	if err != nil {
		if ctx.Err() != nil {
			return nil, bodyTaken, err
		}
		abort.disarm()
		var broke *peertunnel.SourceError
		if errors.As(err, &broke) {
			return nil, bodyTaken, broke
		}
		return nil, bodyTaken, d.unreachable(call.Scope, route, err)
	}
	if answer.Stale() {
		abort.disarm()
		answer.Close()
		return nil, bodyTaken, d.unreachable(call.Scope, route, refusal(answer))
	}
	if !bodyTaken && call.Body.Stream != nil {
		_ = call.Body.Stream.Close()
	}
	if len(answer.Header[peertunnel.HandlerFailureHeader]) > 0 {
		abort.disarm()
		return nil, true, &HandlerError{Message: failureText(answer)}
	}
	for _, name := range []string{peerauth.ResponseVersionHeader, "Transfer-Encoding"} {
		delete(answer.Header, name)
	}
	response = &Response{Status: answer.Status, Header: answer.Header, Body: answer.Body, Upgraded: answer.Upgraded}
	if answer.Status == http.StatusSwitchingProtocols {
		abort.disarm()
		for _, name := range []string{"Upgrade", "Connection", "Sec-Websocket-Accept"} {
			delete(response.Header, name)
		}
		return response, true, nil
	}
	if response.Body.Stream == nil {
		abort.disarm()
	} else {
		abort.answered()
		response.Body.Stream = &abortingBody{ReadCloser: response.Body.Stream, abort: abort}
	}
	return response, true, nil
}

func failureText(answer *peertunnel.Answer) string {
	defer answer.Close()
	if answer.Body.Stream == nil {
		return ""
	}
	text, _ := io.ReadAll(io.LimitReader(answer.Body.Stream, maxFailureText))
	return strings.TrimPrefix(strings.ToValidUTF8(string(text), "�"), handlerFailurePrefix)
}

type abortingBody struct {
	io.ReadCloser
	abort *armedAbort
}

func (b *abortingBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	if err != nil && b.abort.ctx.Err() == nil {
		b.abort.disarm()
	}
	return n, err
}

func (b *abortingBody) Close() error {
	cause := ErrDisconnected
	if b.abort.ctx.Err() != nil {
		cause = context.Cause(b.abort.ctx)
	}
	b.abort.fire(cause)
	return b.ReadCloser.Close()
}

func (d *Dispatcher) RPC(ctx context.Context, call *peertunnel.RPC) (peertunnel.Body, error) {
	argsTaken := false
	defer func() {
		if !argsTaken && call.ArgsStream != nil {
			_ = call.ArgsStream.Close()
		}
	}()
	if !cellscope.ValidCellScope(call.Scope) {
		return peertunnel.Body{}, errors.New("cell scope is malformed or exceeds the fleet storage limit")
	}
	retry := newRouteRetry(d.RetryLimit)
	for {
		if ctx.Err() != nil {
			return peertunnel.Body{}, context.Cause(ctx)
		}
		result, route, err := d.Router.RPC(ctx, call)
		if err != nil && retry.startsOver(err, call.ArgsStream != nil) {
			traceRetry(ctx, call.Scope, Route{}, err, "again: the cell here stopped it before it ran")
			continue
		}
		if err != nil || route == nil {
			return result, err
		}
		if retry.observe(*route) {
			if err := d.await(ctx, retry, call.Scope); err != nil {
				return peertunnel.Body{}, err
			}
			continue
		}
		var taken bool
		result, taken, err = d.remoteRPC(ctx, call, *route)
		argsTaken = argsTaken || taken
		if err == nil {
			return result, nil
		}
		if again, waitErr := d.another(ctx, retry, call.Scope, "rpc", err, taken, false); waitErr != nil {
			return peertunnel.Body{}, waitErr
		} else if !again {
			return peertunnel.Body{}, err
		}
	}
}

func (d *Dispatcher) remoteRPC(ctx context.Context, call *peertunnel.RPC, route Route) (peertunnel.Body, bool, error) {
	if err := d.checkProtocol(call.Scope, route); err != nil {
		return peertunnel.Body{}, false, err
	}
	answer, taken, err := d.Remote.RPC(ctx, peertunnel.Peer{Node: route.Node, Addr: route.Addr}, call)
	if err != nil {
		return peertunnel.Body{}, taken, d.unreachable(call.Scope, route, err)
	}
	if answer.Stale() {
		answer.Close()
		return peertunnel.Body{}, taken, d.unreachable(call.Scope, route, refusal(answer))
	}
	taken = call.ArgsStream != nil
	if Full(answer.Status, answer.Header) {
		answer.Close()
		return peertunnel.Body{}, taken, ErrOverloaded
	}
	if answer.Status >= 200 && answer.Status <= 299 && answer.Body.Stream != nil && !call.JSON &&
		(answer.Body.Length > peertunnel.RPCInline || answer.Body.Length < 0) {
		return answer.Body, taken, nil
	}
	defer answer.Close()
	body := answer.Body.Bytes
	if answer.Body.Stream != nil {
		if body, err = io.ReadAll(io.LimitReader(answer.Body.Stream, peertunnel.MaxForwardBody+1)); err != nil {
			return peertunnel.Body{}, taken, d.unreachable(call.Scope, route, &BodyError{Err: err})
		}
		if len(body) > peertunnel.MaxForwardBody {
			return peertunnel.Body{}, taken, peertunnel.ErrBodyTooLarge
		}
	}
	if answer.Status < 200 || answer.Status > 299 {
		return peertunnel.Body{}, taken, &StatusError{Status: answer.Status, Body: body}
	}
	return peertunnel.Body{Bytes: body}, taken, nil
}

func attemptName(attempt routing.Attempt) string {
	switch attempt {
	case routing.AttemptNotOwner:
		return "NotOwner"
	case routing.AttemptNeverConnected:
		return "NeverConnected"
	case routing.AttemptAmbiguous:
		return "Ambiguous"
	}
	return "Ambiguous"
}

func actionName(action retryAction) string {
	switch action {
	case retryNow:
		return "Redispatch"
	case retryAfterWait:
		return "WaitForOwner"
	case retryStop:
		return "Stop"
	}
	return "Stop"
}
