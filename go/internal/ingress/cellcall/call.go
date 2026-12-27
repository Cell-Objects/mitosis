package cellcall

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strings"

	"github.com/Cell-Objects/mitosis-go/go/internal/line"
	"github.com/Cell-Objects/mitosis-go/go/internal/peertunnel"
	policyline "github.com/Cell-Objects/mitosis-go/go/internal/policy/line"
	wshub "github.com/Cell-Objects/mitosis-go/go/internal/websockets/hub"
)

var (
	ErrDisconnected = line.Cause("the client disconnected", policyline.CallerGone{How: policyline.HungUp})
	ErrVanished     = line.Cause("the client's line died", policyline.CallerGone{How: policyline.Vanished}, ErrDisconnected)
	ErrAborted      = line.Cause("the caller aborted the call", policyline.CallerGone{How: policyline.Aborted})
	ErrShutdown     = peertunnel.ErrShutdown
)

type Call struct {
	Scope           string
	Name            string
	RequestID       peertunnel.RequestID
	Method          string
	URL             string
	Header          http.Header
	Body            peertunnel.Body
	Forwarded       bool
	CapacityHandoff bool
	Visitor         string
	Origin          any
}

type Response struct {
	Status    int
	Header    http.Header
	Body      peertunnel.Body
	WebSocket *wshub.Socket
	Upgraded  net.Conn
}

func (r *Response) Close() {
	if r.Body.Stream != nil {
		_ = r.Body.Stream.Close()
	}
	if r.Upgraded != nil {
		_ = r.Upgraded.Close()
	}
}

type Route struct {
	Node     string
	Addr     string
	Epoch    uint64
	Protocol uint16
}

type Router interface {
	Fetch(ctx context.Context, call *Call) (*Response, *Route, error)
	RPC(ctx context.Context, call *peertunnel.RPC) (result peertunnel.Body, route *Route, err error)
	Forget(ctx context.Context, scope string, route Route)
	Abort(scope string, id peertunnel.RequestID, cause error)
}

type Sockets interface {
	Serve(ctx context.Context, socket wshub.Socket, conn net.Conn)
	Reject(ctx context.Context, socket wshub.Socket, reason string)
}

const CapacityExhausted = "CapacityExhausted"

type RouteError struct {
	Reason string
}

func (e *RouteError) Error() string { return "route failed: " + e.Reason }

type GateError struct {
	Verdict string
	Handler error
}

func (e *GateError) Error() string {
	if e.Handler != nil {
		return fmt.Sprintf("route failed: %s: %v", e.Verdict, e.Handler)
	}
	return "route failed: " + e.Verdict
}

func (e *GateError) Unwrap() error { return e.Handler }

const OverloadMarker = "cellobjects-internal-cell-overload-7ec38c64-12d7-4ddc-9e77-b63f9dc14130"

var ErrOverloaded = errors.New("cell overload: admission refused (" + OverloadMarker + ")")

func Words(err error) string {
	if words, ok := err.(interface{ Words() string }); ok {
		return words.Words()
	}
	return err.Error()
}

func Overload(err error) bool {
	return err != nil && (errors.Is(err, ErrOverloaded) || strings.Contains(Words(err), OverloadMarker) ||
		strings.Contains(err.Error(), OverloadMarker))
}

type HandlerError struct{ Message string }

func (e *HandlerError) Error() string { return e.Message }

type UnreachableError struct {
	Scope string
	Owner string
	Err   error
}

func (e *UnreachableError) Error() string {
	return fmt.Sprintf("cell %s on %s: %v", e.Scope, e.Owner, e.Err)
}

func (e *UnreachableError) Unwrap() error { return e.Err }

func (e *UnreachableError) Stale() bool { return errors.Is(e.Err, errRefused) }

var ErrStaleOwner = errors.New("remote owner remained stale until the retry deadline")

var ErrNotRun = errors.New("the cell stopped this request before its handler ran")

type StatusError struct {
	Status int
	Body   []byte
}

func (e *StatusError) Error() string {
	return fmt.Sprintf("RPC owner returned %d: %s", e.Status, e.Body)
}

type BodyError struct{ Err error }

func (e *BodyError) Error() string { return "the owner's answer could not be read: " + e.Err.Error() }
func (e *BodyError) Unwrap() error { return e.Err }

var errWithoutUpgrade = errors.New("TypeError: Worker tried to return a WebSocket in a response to a " +
	"request which did not contain the header \"Upgrade: websocket\".")

func ErrWithoutUpgrade() error { return errWithoutUpgrade }

func asksForWebSocket(header http.Header) bool {
	for _, value := range header["Upgrade"] {
		if strings.EqualFold(value, "websocket") {
			return true
		}
	}
	return false
}
