package operator

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/fleetjson"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/peerauth"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/place"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/records"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/httpstatus"
	"github.com/Cell-Objects/mitosis-go/go/internal/trace"
)

const connectTimeout = 5 * time.Second

type Subject struct {
	Noun    string
	Source  string
	Timeout time.Duration
	Writes  bool
}

type Directory interface {
	NodeLeaseIDs(ctx context.Context) ([]string, error)
	LiveNodeLease(ctx context.Context, node string) (lease records.NodeLease, live bool, err error)
}

type Fleet struct {
	Directory     Directory
	Secrets       peerauth.SecretStore
	PublicAddress func(addr string) (public bool, err error)
	AllowPublic   bool
	Authenticate  func(*http.Request) error
}

var ErrNoNodes = errors.New("no node leases in the bucket")

type Reachable struct {
	ask     peerauth.Asker
	carrier *http.Transport
	subject Subject
	path    string
	nodes   []entrance
	Advice  func(context.Context) string
	Store   io.Closer
}

type entrance struct {
	peerauth.Target
	url string
}

func Open(ctx context.Context, fleet Fleet, subject Subject, scope string, name *string) (reachable *Reachable, err error) {
	if trace.Fleet.On() {
		var span *trace.Span
		ctx, span = trace.Fleet.Begin(ctx, "fleet.operator.open", slog.String("noun", subject.Noun),
			slog.String("source", subject.Source), slog.String("scope", scope), slog.Bool("named", name != nil),
			slog.Duration("timeout", subject.Timeout))
		defer func() {
			var nodes []string
			if reachable != nil {
				for _, node := range reachable.nodes {
					nodes = append(nodes, node.Node)
				}
			}
			span.End(slog.Any("entrances", nodes), trace.Err(err))
		}()
	}
	live, err := liveNodes(ctx, fleet, subject.Source)
	if err != nil {
		return nil, err
	}
	key, err := peerauth.LoadExisting(ctx, fleet.Secrets)
	if err != nil {
		return nil, err
	}
	auth, err := peerauth.New(key, subject.Source)
	if err != nil {
		return nil, err
	}
	path := RuntimePath(scope, name)
	for i := range live {
		live[i].url += path
	}
	token := http.Request{Header: http.Header{}}
	if err := fleet.Authenticate(&token); err != nil {
		return nil, err
	}
	carrier := &http.Transport{
		Proxy:       nil,
		DialContext: (&net.Dialer{Timeout: connectTimeout}).DialContext,
	}
	return &Reachable{
		ask: peerauth.Asker{Auth: auth, Carrier: carrier, Authorize: func(header http.Header) bool {
			maps.Copy(header, token.Header)
			return len(token.Header) > 0
		}},
		carrier: carrier,
		subject: subject,
		path:    path,
		nodes:   live,
	}, nil
}

func (r *Reachable) Close() {
	r.carrier.CloseIdleConnections()
	if r.Store != nil {
		_ = r.Store.Close()
	}
}

func RuntimePath(scope string, name *string) string {
	path := "/runtime/" + scope
	if name != nil {
		path += "?name=" + formEncode(*name)
	}
	return path
}

func formEncode(text string) string {
	const upperHex = "0123456789ABCDEF"
	var out strings.Builder
	for i := 0; i < len(text); i++ {
		switch b := text[i]; {
		case b >= '0' && b <= '9', b >= 'A' && b <= 'Z', b >= 'a' && b <= 'z',
			b == '*', b == '-', b == '.', b == '_':
			out.WriteByte(b)
		case b == ' ':
			out.WriteByte('+')
		default:
			out.Write([]byte{'%', upperHex[b>>4], upperHex[b&15]})
		}
	}
	return out.String()
}

func (r *Reachable) Call(ctx context.Context, body any) (result json.RawMessage, err error) {
	payload, err := fleetjson.Marshal(body)
	if err != nil {
		return nil, fmt.Errorf("encode the request: %w", err)
	}
	if trace.Fleet.On() {
		var span *trace.Span
		ctx, span = trace.Fleet.Begin(ctx, "fleet.operator.call", slog.String("noun", r.subject.Noun),
			slog.String("path", r.path), slog.Int("entrances", len(r.nodes)), slog.Int("payload_bytes", len(payload)))
		defer func() { span.End(slog.Int("result_bytes", len(result)), trace.Err(err)) }()
	}
	var refused []string
	for i, node := range r.nodes {
		last := i+1 == len(r.nodes)
		status, text, err := r.post(ctx, node, payload)
		if err != nil {
			if isConnect(err) && !last {
				if trace.Fleet.On() {
					traceEntrance(ctx, node, "not_connected_next", 0, err)
				}
				refused = append(refused, node.url+": "+err.Error())
				continue
			}
			if trace.Fleet.On() {
				traceEntrance(ctx, node, "failed", 0, err)
			}
			return nil, fmt.Errorf("reach the %s at %s%s: %w", r.subject.Noun, node.url, Report(refused), err)
		}
		if status.code == http.StatusServiceUnavailable && !last {
			if strings.Contains(text, `"draining"`) {
				if trace.Fleet.On() {
					traceEntrance(ctx, node, "draining_next", status.code, nil)
				}
				refused = append(refused, node.url+": the node is draining")
				continue
			}
			if strings.Contains(text, "dispatcher unavailable") {
				if trace.Fleet.On() {
					traceEntrance(ctx, node, "no_dispatcher_next", status.code, nil)
				}
				refused = append(refused, node.url+": the node's dispatcher is unavailable")
				continue
			}
		}
		if trace.Fleet.On() {
			traceEntrance(ctx, node, "answered", status.code, nil)
		}
		return r.reply(ctx, status, text, refused)
	}
	return nil, errors.New("no node in the fleet answered" + Report(refused))
}

func traceEntrance(ctx context.Context, node entrance, outcome string, status int, err error) {
	trace.Fleet.Event(ctx, "fleet.operator.call.entrance", trace.Peer(node.Node), trace.Outcome(outcome),
		slog.String("url", node.url), slog.Int("status", status), trace.Err(err))
}

type httpStatus struct {
	code int
	text string
}

func (r *Reachable) post(ctx context.Context, node entrance, payload []byte) (httpStatus, string, error) {
	ctx, cancel := context.WithTimeout(ctx, r.subject.Timeout)
	defer cancel()
	answer, body, err := r.ask.AskStream(ctx, node.Target, r.path, payload)
	if other := (*peerauth.NotServed)(nil); errors.As(err, &other) {
		return node.notServed(other)
	}
	if err != nil {
		return httpStatus{}, "", err
	}
	defer func() { _ = body.Close() }()
	text, err := io.ReadAll(body)
	if err != nil {
		return httpStatus{}, "", fmt.Errorf("read the reply: %w", err)
	}
	return httpStatus{code: answer.Status, text: httpstatus.Display(answer.Status)}, strings.ToValidUTF8(string(text), "\uFFFD"), nil
}

func (e entrance) notServed(other *peerauth.NotServed) (httpStatus, string, error) {
	switch by := other.Says.(type) {
	case peerauth.NotMe:
		return httpStatus{}, "", &NotTheRun{Asked: e.Names, By: by}
	case peerauth.Unsigned:
		if other.Status < 200 || other.Status > 299 {
			return httpStatus{code: other.Status, text: httpstatus.Display(other.Status)}, by.Said, nil
		}
		return httpStatus{}, "", fmt.Errorf("the answer is not signed by the node %s. The command may have run. "+
			"The node may be of an older version: update the nodes first, then this program. Or another program answers at its address", e.Node)
	case peerauth.Served, peerauth.Replayed:
	}
	return httpStatus{}, "", other
}

type NotTheRun struct {
	Asked place.Names
	By    peerauth.NotMe
}

func (e *NotTheRun) Error() string {
	return fmt.Sprintf("the node %s at that address is %s, not %s that its lease named: it ran nothing; run the command again",
		e.By.Node, e.By.Names, e.Asked)
}

func (r *Reachable) reply(ctx context.Context, status httpStatus, text string, refused []string) (json.RawMessage, error) {
	var members map[string]json.RawMessage
	var shape *json.UnmarshalTypeError
	if err := json.Unmarshal([]byte(text), &members); err != nil && !errors.As(err, &shape) {
		return nil, fmt.Errorf("decode the reply (%s): %s: %w", status.text, text, err)
	}
	var message *string
	if err := json.Unmarshal(members["error"], &message); err == nil && message != nil {
		if *message == "RestoreFailed" && r.Advice != nil {
			if advice := r.Advice(ctx); advice != "" {
				*message += ": " + advice
			}
		}
		return nil, errors.New(*message + Report(refused))
	}
	if status.code < 200 || status.code > 299 {
		return nil, fmt.Errorf("the %s refused the request (%s): %s%s", r.subject.Noun, status.text, text, Report(refused))
	}
	result, ok := members["result"]
	if !ok {
		return nil, fmt.Errorf("the reply carried no result: %s%s", text, Report(refused))
	}
	return result, nil
}

func isConnect(err error) bool {
	var operation *net.OpError
	return errors.As(err, &operation) && operation.Op == "dial"
}

func liveNodes(ctx context.Context, fleet Fleet, source string) ([]entrance, error) {
	nodes, err := fleet.Directory.NodeLeaseIDs(ctx)
	if err != nil {
		return nil, err
	}
	if len(nodes) == 0 {
		return nil, fmt.Errorf("%w; cellobjects %s needs a running fleet", ErrNoNodes, source)
	}
	var live []entrance
	var refused []string
	for _, node := range nodes {
		lease, ok, err := fleet.Directory.LiveNodeLease(ctx, node)
		if err != nil {
			refused = append(refused, node+": "+err.Error())
			continue
		}
		if !ok {
			continue
		}
		public, err := fleet.PublicAddress(lease.Addr)
		if err != nil {
			refused = append(refused, fmt.Sprintf("%s: malformed address %q: %v", node, lease.Addr, err))
			continue
		}
		if public && !fleet.AllowPublic {
			refused = append(refused, fmt.Sprintf(
				"%s: public advertise address %s; use a private overlay or --unsafe-public-advertise", node, lease.Addr))
			continue
		}
		names := place.Names{Place: lease.Place}
		names.Run, _ = place.ParseRun(lease.Generation)
		live = append(live, entrance{Target: peerauth.Target{Node: node, Addr: lease.Addr, Names: names}, url: "http://" + lease.Addr})
	}
	if trace.Fleet.On() {
		names := make([]string, len(live))
		for i, node := range live {
			names[i] = node.Node
		}
		trace.Fleet.Event(ctx, "fleet.operator.live_nodes", slog.Int("leases", len(nodes)), slog.Any("live", names),
			slog.Bool("allow_public", fleet.AllowPublic), slog.Any("refused", refused))
	}
	if len(live) == 0 {
		return nil, errors.New("no node in the fleet is reachable; every lease is expired or refused" + Report(refused))
	}
	return live, nil
}

func Report(refused []string) string {
	if len(refused) == 0 {
		return ""
	}
	return "\n  " + strings.Join(refused, "\n  ")
}
