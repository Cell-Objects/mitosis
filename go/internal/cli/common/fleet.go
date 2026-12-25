package common

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"

	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/bucket"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/operator"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/peerauth"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/records"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
)

func OpenStore(ctx context.Context, s Storage) (*bucket.Store, error) {
	return bucket.Open(ctx, bucket.OpenOptions{
		URL: s.Bucket, Endpoint: s.Endpoint.Value, Region: s.Region, Timeouts: s.Timeouts,
	})
}

func OpenBucket(ctx context.Context, s Storage) (*bucket.Store, error) {
	store, err := OpenStore(ctx, s)
	if err != nil {
		return nil, err
	}
	if err := ValidateBucket(ctx, store); err != nil {
		_ = store.Close()
		return nil, err
	}
	return store, nil
}

func ValidateBucket(ctx context.Context, store *bucket.Store) error {
	if err := store.Validate(ctx); err != nil {
		return &UnreachableError{Bucket: store.Scheme() + "://" + store.Name(), Err: err}
	}
	return nil
}

type UnreachableError struct {
	Bucket string
	Err    error
}

func (e *UnreachableError) Error() string {
	return "bucket unavailable or inaccessible: " + e.Bucket + ": " + e.Err.Error()
}

func (e *UnreachableError) Unwrap() error { return e.Err }

func (e *Env) openOperator(ctx context.Context, s Storage, subject operator.Subject, scope string, name *string) (*operator.Reachable, error) {
	store, err := OpenStore(ctx, s)
	if err != nil {
		return nil, err
	}
	defer func() { _ = store.Close() }()
	return e.OperatorOver(ctx, store, s.UnsafePublicAdvertise, subject, scope, name)
}

func (e *Env) OperatorOver(ctx context.Context, store *bucket.Store, allowPublic bool, subject operator.Subject, scope string, name *string) (*operator.Reachable, error) {
	return operator.Open(ctx, operator.Fleet{
		Directory: Directory{Store: store, Now: e.nowMs},
		Secrets:   Secrets{Store: store},
		PublicAddress: func(addr string) (bool, error) {
			advertise, err := ParseAdvertise(addr)
			return advertise.IsPublicIP(), err
		},
		AllowPublic:  allowPublic,
		Authenticate: e.Authenticate,
	}, subject, scope, name)
}

func (e *Env) nowMs() uint64 { return uint64(max(e.Now().UnixMilli(), 0)) }

type Directory struct {
	Store *bucket.Store
	Now   func() uint64
}

var _ operator.Directory = Directory{}

func (d Directory) NodeLeaseIDs(ctx context.Context) ([]string, error) {
	objects, err := d.Store.List(ctx, records.NodeLeasePrefix)
	if err != nil {
		return nil, fmt.Errorf("enumerate node leases: %w", err)
	}
	var nodes []string
	for _, object := range objects {
		if node, ok := records.NodeFromLeaseKey(object.Key); ok && node != "" {
			nodes = append(nodes, node)
		}
	}
	slices.Sort(nodes)
	return slices.Compact(nodes), nil
}

func (d Directory) LiveNodeLease(ctx context.Context, node string) (lease records.NodeLease, live bool, err error) {
	key := records.NodeLeaseKey(node)
	location := d.Store.Scheme() + "://" + d.Store.Name() + "/" + key
	body, found, err := outcome.Get(d.Store.Lookup(ctx, key))
	if err != nil {
		return lease, false, err
	}
	if !found {
		return lease, false, fmt.Errorf("read %s: no such key", location)
	}
	lease, err = records.DecodeNodeLease(body)
	if err != nil {
		return lease, false, fmt.Errorf("decode %s: %w", location, err)
	}
	if lease.Node != node {
		return lease, false, fmt.Errorf("node lease %s identifies unexpected node %s", key, DebugString(lease.Node))
	}
	if lease.ExpiresMs <= d.Now() {
		return lease, false, nil
	}
	if lease.Addr == "" {
		return lease, false, fmt.Errorf("node %s lease has no advertised address", node)
	}
	return lease, true, nil
}

type Secrets struct{ Store *bucket.Store }

var _ peerauth.SecretStore = Secrets{}

func (s Secrets) Location() string { return s.Store.Scheme() + "://" + s.Store.Name() }

func (s Secrets) Get(ctx context.Context, key string) outcome.Read[[]byte] {
	return s.Store.Lookup(ctx, key)
}

func (s Secrets) Create(ctx context.Context, key string, body []byte) outcome.Write {
	return s.Store.PutCAS(ctx, key, body, bucket.IfAbsent())
}

const OperatorTokenVar = "CELLOBJECTS_OPERATOR_TOKEN"

func (e *Env) OperatorToken() outcome.Read[string] {

	value, set, err := outcome.Get(e.Value(OperatorTokenVar))
	switch {
	case err != nil:
		return outcome.Failed[string]{Err: errors.New(OperatorTokenVar + " must be UTF-8")}
	case !set:
		return outcome.Absent[string]{}
	case value == "":
		return outcome.Failed[string]{Err: errors.New(OperatorTokenVar +
			" is set but empty; unset it for an open internal listener or set a token")}
	case strings.Trim(value, " \t") != value:
		return outcome.Failed[string]{Err: errors.New(OperatorTokenVar +
			" starts or ends with whitespace, which an Authorization header drops")}
	}
	for i := 0; i < len(value); i++ {
		if b := value[i]; b < 0x20 && b != '\t' || b == 0x7f {
			return outcome.Failed[string]{Err: errors.New(OperatorTokenVar +
				" cannot travel in an Authorization header: failed to parse header value")}
		}
	}
	return outcome.Found[string]{Value: value}
}

func (e *Env) Authenticate(request *http.Request) error {
	token, err := outcome.Optional(e.OperatorToken())
	if err != nil {
		return err
	}
	if token.IsSome() {
		request.Header.Set("Authorization", "Bearer "+token.Value)
	}
	return nil
}

func TokenRefusal(response *http.Response, sent bool) (reason string, refused bool) {
	if response.StatusCode != http.StatusUnauthorized || response.Header.Get("WWW-Authenticate") != "Bearer" {
		return "", false
	}
	if sent {
		return "the node refused this " + OperatorTokenVar + ": it holds a different one", true
	}
	return "the node requires " + OperatorTokenVar + ", which is not set here", true
}
