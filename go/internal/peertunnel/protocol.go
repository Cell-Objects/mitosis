package peertunnel

import (
	"context"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/line"
	policyline "github.com/Cell-Objects/mitosis-go/go/internal/policy/line"
)

const (
	streamWindow = 256 << 10
	connWindow   = 4<<20 - 1
	maxStreams   = connWindow / streamWindow
)

func HTTP2(p policyline.Peer) *http.HTTP2Config {
	return line.Pings(&http.HTTP2Config{
		MaxConcurrentStreams:          maxStreams,
		MaxReceiveBufferPerStream:     streamWindow,
		MaxReceiveBufferPerConnection: connWindow,
	}, p.Ping, p.PingAnswer)
}

func Configure(server *http.Server, p policyline.Peer) {
	server.Protocols = new(http.Protocols)
	server.Protocols.SetHTTP1(true)
	server.Protocols.SetUnencryptedHTTP2(true)
	server.HTTP2 = HTTP2(p)
	if server.ReadHeaderTimeout == 0 {
		server.ReadHeaderTimeout = p.Idle
	}
	if server.IdleTimeout == 0 {
		server.IdleTimeout = p.Idle
	}
	connContext := server.ConnContext
	server.ConnContext = func(ctx context.Context, c net.Conn) context.Context {
		if connContext != nil {
			ctx = connContext(ctx, c)
		}
		return ConnContext(ctx, c)
	}
	connState := server.ConnState
	server.ConnState = func(c net.Conn, state http.ConnState) {
		if state == http.StateIdle {
			_ = c.SetReadDeadline(time.Time{})
		}
		if connState != nil {
			connState(c, state)
		}
	}
}

func appHeader(into, from http.Header) {
	for name, values := range from {
		into[appPrefix+http.CanonicalHeaderKey(name)] = values
	}
}

func fromAppHeader(from http.Header) http.Header {
	header := http.Header{}
	for name, values := range from {
		if rest, ok := strings.CutPrefix(name, appPrefix); ok {
			header[rest] = values
		}
	}
	return header
}

const (
	Path      = "/peer/call/"
	fetchPath = Path + "do"
	rpcPath   = Path + "rpc"
)

const (
	scopeHeader     = "X-Cells-Scope"
	nameHeader      = "X-Cells-Do-Name"
	requestIDHeader = "X-Cells-Request-Id"
	handoffHeader   = "X-Cells-Capacity-Handoff"
	rpcMethodHeader = "X-Cells-Rpc-Method"
	methodHeader    = "X-Cells-Method"
	urlHeader       = "X-Cells-Url"
	statusHeader    = "X-Cells-Status"
	appPrefix       = "X-Cells-H-"
)

const (
	StaleRouteHeader     = "X-Cells-Route-Error"
	StaleRouteValue      = "stale-owner"
	NotRunHeader         = "X-Cells-Not-Run"
	HandlerFailureHeader = "X-Cells-Handler-Failure"
)

const MaxForwardBody = 1<<30 + 1<<20

type RequestID struct{ Hi, Lo uint64 }

func (id RequestID) String() string { return fmt.Sprintf("%016x%016x", id.Hi, id.Lo) }

func ParseRequestID(text string) (id RequestID, ok bool) {
	digits := strings.TrimPrefix(text, "+")
	if digits == "" {
		return id, false
	}
	for i := 0; i < len(digits); i++ {
		if !strings.ContainsRune("0123456789abcdefABCDEF", rune(digits[i])) {
			return id, false
		}
	}
	value, ok := new(big.Int).SetString(digits, 16)
	if !ok || value.BitLen() > 128 {
		return id, false
	}
	id.Lo = new(big.Int).And(value, new(big.Int).SetUint64(^uint64(0))).Uint64()
	id.Hi = new(big.Int).Rsh(value, 64).Uint64()
	return id, true
}

type Body struct {
	Bytes  []byte
	Stream io.ReadCloser
	Length int64
}

func (b Body) close() {
	if b.Stream != nil {
		_ = b.Stream.Close()
	}
}

type Fetch struct {
	Scope           string
	Name            string
	RequestID       RequestID
	CapacityHandoff bool

	Method string
	URL    string
	Header http.Header
	Body   Body
}

type RPC struct {
	Scope      string
	Name       string
	Method     string
	Args       []byte
	ArgsStream io.ReadCloser
	ArgsLength int64
	JSON       bool
}

const RPCInline = 1 << 20

type Answer struct {
	Status   int
	Header   http.Header
	Body     Body
	Upgraded net.Conn
	Upgrade  func(net.Conn)
}

func (a *Answer) Stale() bool { return a.Header.Get(StaleRouteHeader) == StaleRouteValue }

func (a *Answer) NotRun() bool { return a.Stale() && len(a.Header[NotRunHeader]) > 0 }

func (a *Answer) Close() {
	a.Body.close()
	if a.Upgraded != nil {
		_ = a.Upgraded.Close()
	}
}

func visible(value string) (string, bool) {
	for i := 0; i < len(value); i++ {
		if b := value[i]; (b < 0x20 && b != '\t') || b >= 0x7f {
			return "", false
		}
	}
	return value, true
}
