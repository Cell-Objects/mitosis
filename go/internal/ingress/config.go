package ingress

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/peerauth"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/place"
	"github.com/Cell-Objects/mitosis-go/go/internal/ingress/assets"
	"github.com/Cell-Objects/mitosis-go/go/internal/ingress/cellcall"
	"github.com/Cell-Objects/mitosis-go/go/internal/ingress/optoken"
	"github.com/Cell-Objects/mitosis-go/go/internal/ingress/requesturl"
	"github.com/Cell-Objects/mitosis-go/go/internal/peertunnel"
	policyline "github.com/Cell-Objects/mitosis-go/go/internal/policy/line"
	wshub "github.com/Cell-Objects/mitosis-go/go/internal/websockets/hub"
	wstunnel "github.com/Cell-Objects/mitosis-go/go/internal/websockets/tunnel"
)

const (
	MaxRequestBody = 1 << 30
)

type Request struct {
	RequestID peertunnel.RequestID
	Method    string
	URL       string
	Header    http.Header
	Body      peertunnel.Body
}

var ErrUnknownApp = errors.New("unknown app hostname")

type Deployment interface {
	Assets() *assets.Resolver
	Fetch(ctx context.Context, request *Request) (*cellcall.Response, error)
	Release()
	UploadSilence() time.Duration
}

type RefusedError struct{ Reason string }

func (e *RefusedError) Error() string { return e.Reason }

type Cells interface {
	Fetch(ctx context.Context, call *cellcall.Call) (*cellcall.Response, error)
}

type Sockets interface {
	cellcall.Sockets
	Shutdown(ctx context.Context)
}

var _ Sockets = (*wshub.Hub)(nil)

type Node interface {
	Healthy(ctx context.Context) bool
	State(ctx context.Context) string
	Reload(ctx context.Context) Reload
	PauseRebalance(paused bool) bool
	Shutdown(preserve bool)
	CellScope(id string) (string, error)
	Locate(ctx context.Context, cell string) (local bool, route cellcall.Route, err error)
	Evict(ctx context.Context, cell string) Eviction
	AcceptHandoff(ctx context.Context, cell string, released uint64) Handoff
	TakeAlarmNote(ctx context.Context, cell string, atMs int64) error
	Probe(challenge string) ([]byte, error)
}

type Reload struct {
	Outcome    string
	Generation uint64
	Version    string
	Prefix     string
	Error      string
}

type Eviction struct {
	Status int
	Kind   string
	Reason string
}

type Handoff struct {
	Accepted bool
	Owner    cellcall.Route
}

type Verifier interface {
	Source() string
	Verify(method, pathAndQuery string, header http.Header, body []byte, expectedTarget string) error
	VerifyNames(header http.Header) (peerauth.RequestNames, error)
	Names() place.Names
	SignAnswer(request http.Header, method, pathAndQuery string, status int, code peerauth.Code, body []byte) http.Header
}

type Tunnel interface {
	http.Handler
	Shutdown(ctx context.Context)
}

type Config struct {
	AppHealthy       func(context.Context, string) bool                `optional:"a node of one app: the node's health is the app's"`
	ReloadApp        func(ctx context.Context, id string) Reload       `optional:"a node of one app: /reload reloads the node's one deployment"`
	Deployment       func() Deployment                                 `required:"says which deployment serves a request"`
	PublicDeployment func(context.Context, string) (Deployment, error) `optional:"a node of one app: every request runs on Deployment"`
	Cells            Cells                                             `required:"calls cells"`
	Sockets          Sockets                                           `required:"holds the clients' WebSockets, and closes them at the stop"`
	Node             Node                                              `required:"answers health, /state and the operator's commands"`
	Verifier         Verifier                                          `required:"checks the signature of a call from another node"`
	Aborts           interface {
		Abort(scope string, id peertunnel.RequestID, cause error)
	} `required:"ends a call another node gave up"`
	Splices *wstunnel.Splices `optional:"the server keeps its own: the splices of other parts are not ended at the stop"`
	Tunnel  Tunnel            `required:"takes the calls of other nodes, and lets them end at the stop"`
	NodeLog http.Handler      `required:"keeps copies of other nodes' saves"`

	Operator   *optoken.Gate               `required:"checks the operator's token"`
	URLs       *requesturl.Builder         `required:"builds the address a Worker sees"`
	RequestID  func() peertunnel.RequestID `required:"names a call, so that it can be ended"`
	Log        *slog.Logger
	MaxBody    int64
	StallLimit time.Duration
	Lines      policyline.Rules
}
