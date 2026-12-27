package ingress

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/peerauth"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/place"
	"github.com/Cell-Objects/mitosis-go/go/internal/ingress/assets"
	"github.com/Cell-Objects/mitosis-go/go/internal/ingress/cellcall"
	"github.com/Cell-Objects/mitosis-go/go/internal/ingress/optoken"
	"github.com/Cell-Objects/mitosis-go/go/internal/ingress/requesturl"
	"github.com/Cell-Objects/mitosis-go/go/internal/line"
	"github.com/Cell-Objects/mitosis-go/go/internal/peertunnel"
	policyline "github.com/Cell-Objects/mitosis-go/go/internal/policy/line"
	wshub "github.com/Cell-Objects/mitosis-go/go/internal/websockets/hub"
	wstunnel "github.com/Cell-Objects/mitosis-go/go/internal/websockets/tunnel"
)

const (
	MaxRequestBody = 1 << 30
)

type Request struct {
	Number *Number
	Method string
	URL    string
	Header http.Header
	CF     string
	Body   peertunnel.Body
	Held   *line.Share
}

var ErrUnknownApp = errors.New("unknown app hostname")

type Deployment interface {
	Assets() *assets.Resolver
	Fetch(ctx context.Context, request *Request) (*cellcall.Response, error)
	Release()
	UploadSilence() time.Duration
	Uploads() *line.Unfinished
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

var ErrUnknownObject = errors.New("unknown object")

type Reload struct {
	Outcome    string
	Generation uint64
	Version    string
	Prefix     string
	NewScripts map[string]string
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
	Open(method, pathAndQuery string, header http.Header, expectedTarget string, body io.Reader, limit int64) ([]byte, error)
	VerifyNames(header http.Header) (peerauth.RequestNames, error)
	Names() place.Names
	SignAnswer(request http.Header, method, pathAndQuery string, status int, code peerauth.Code, body []byte) http.Header
}

type Tunnel interface {
	http.Handler
	Shutdown(ctx context.Context)
}

type Config struct {
	AppHealthy       func(context.Context, string) bool                              `optional:"a node of one app: the node's health is the app's"`
	ReloadApp        func(ctx context.Context, id string) Reload                     `optional:"a node of one app: /reload reloads the node's one deployment"`
	Deployment       func() Deployment                                               `required:"says which deployment serves a request"`
	PublicDeployment func(context.Context, string) (Deployment, *slog.Logger, error) `optional:"a node of one app: every request runs on Deployment"`
	Cells            Cells                                                           `required:"calls cells"`
	Sockets          Sockets                                                         `required:"holds the clients' WebSockets, and closes them at the stop"`
	Node             Node                                                            `required:"answers health, /state and the operator's commands"`
	Verifier         Verifier                                                        `required:"checks the signature of a call from another node"`
	Aborts           interface {
		Abort(scope string, id peertunnel.RequestID, cause error)
	} `required:"ends a call another node gave up"`
	Splices *wstunnel.Splices `optional:"the server keeps its own: the splices of other parts are not ended at the stop"`
	Tunnel  Tunnel            `required:"takes the calls of other nodes, and lets them end at the stop"`
	NodeLog http.Handler      `required:"keeps copies of other nodes' saves"`

	Operator           *optoken.Gate               `required:"checks the operator's token"`
	URLs               *requesturl.Builder         `required:"builds the address a Worker sees"`
	RequestID          func() peertunnel.RequestID `required:"names a call, so that it can be ended"`
	Log                *slog.Logger
	ShowErrors         bool
	MaxBody            int64
	StallLimit         time.Duration
	VisitorConnections int              `required:"keeps files and memory for the node's own work, whoever visits"`
	Unfinished         *line.Unfinished `required:"bounds what the half-arrived bodies of all visitors take"`
	Lines              policyline.Rules
}
