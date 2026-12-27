package r2

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/Cell-Objects/mitosis-go/go/internal/deploy"
	"github.com/Cell-Objects/mitosis-go/go/internal/egress/dial"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/bucket"
	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/parts"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/rustdebug"
)

const (
	remoteNamePrefix = "@remote/"

	CredentialVarPrefix = "CELLOBJECTS_R2__"

	errorTextMax = 160
)

type timing struct {
	proof                time.Duration
	retryFirst, retryMax time.Duration
	logEvery             time.Duration
}

var liveTiming = timing{
	proof: 20 * time.Second, retryFirst: time.Second, retryMax: 15 * time.Second, logEvery: time.Minute,
}

func CredentialVars(binding string) (accessKeyID, secretAccessKey string) {
	return CredentialVarPrefix + binding + "__ACCESS_KEY_ID", CredentialVarPrefix + binding + "__SECRET_ACCESS_KEY"
}

type RemoteConfig struct {
	App             string
	Binding         string
	Endpoint        string
	Bucket          string
	Region          string
	AccessKeyID     string
	SecretAccessKey string
}

func RemoteConfigFromManifest(binding map[string]any, vars map[string]string) (RemoteConfig, error) {
	field := func(name string) string {
		text, _ := binding[name].(string)
		return text
	}
	config := RemoteConfig{
		Binding: field("name"), Endpoint: field("endpoint"), Bucket: field("bucket"), Region: "auto",
	}
	if region, ok := binding["region"].(string); ok {
		config.Region = region
	}
	if config.Binding == "" {
		return RemoteConfig{}, errors.New("an r2_remote_bucket binding has no name")
	}
	refused := func(format string, args ...any) (RemoteConfig, error) {
		return RemoteConfig{}, fmt.Errorf("r2 remote bucket %s: %s", config.Binding, fmt.Sprintf(format, args...))
	}
	keyVar, secretVar := CredentialVars(config.Binding)
	config.AccessKeyID, config.SecretAccessKey = vars[keyVar], vars[secretVar]
	switch {
	case config.AccessKeyID == "":
		return refused("the deployment has no var %s", keyVar)
	case config.SecretAccessKey == "":
		return refused("the deployment has no var %s", secretVar)
	case !deploy.ValidHTTPSEndpoint(config.Endpoint):
		return refused("the endpoint is not https://HOST[:PORT]")
	case !ValidRemoteBucket(config.Bucket):
		return refused("%s is not an R2 bucket name", rustdebug.String(config.Bucket))
	}
	return config, nil
}

func ValidRemoteBucket(name string) bool {
	if len(name) < 3 || len(name) > 63 || name[0] == '-' || name[len(name)-1] == '-' {
		return false
	}
	for _, c := range []byte(name) {
		if c != '-' && (c < '0' || c > '9') && (c < 'a' || c > 'z') {
			return false
		}
	}
	return true
}

func OpenRemote(ctx context.Context, config RemoteConfig, dial bucket.DialFunc) (*bucket.Store, error) {
	if dial == nil {
		return nil, parts.Cannot("open a bucket of an application's own", "nothing here says where it may reach")
	}
	return bucket.Open(ctx, bucket.OpenOptions{
		URL: "s3://" + config.Bucket, Endpoint: config.Endpoint, Region: config.Region,
		Credentials: &bucket.StaticCredentials{
			AccessKeyID: config.AccessKeyID, SecretAccessKey: config.SecretAccessKey,
		},
		App: "r2-remote", NoProxy: true, Dial: dial, Remote: true,
		Env: bucket.IsolatedEnvironment(),
	})
}

func Dialing(dialer *dial.Dialer) func(app string) bucket.DialFunc {
	return func(app string) bucket.DialFunc {
		return func(ctx context.Context, _, address string) (net.Conn, error) {
			host, port, err := net.SplitHostPort(address)
			if err != nil {
				return nil, err
			}
			number, err := strconv.ParseUint(port, 10, 16)
			if err != nil {
				return nil, err
			}
			conn, err := dialer.Dial(ctx, dial.Target{Tenant: app, Host: host, Port: uint16(number), Channel: dial.R2Open, Scheme: "https"})
			var denied *dial.Denied
			switch {
			case errors.As(err, &denied):
				return nil, &bucket.Error{Kind: bucket.KindNotSent, Op: "connect", Err: err}
			case err != nil:
				return nil, err
			}
			return conn, nil
		}
	}
}

type remote struct {
	config     RemoteConfig
	store      *Store
	opened     bool
	generation uint64
	gate       chan struct{}
	failures   int
	retryAt    time.Time
	refusal    error

	mu      sync.Mutex
	proved  *bucket.Store
	logged  time.Time
	dropped bool
}

func (s *Store) RegisterRemote(config RemoteConfig) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i, remote := range s.remotes {
		if remote.config == config {
			return remoteNamePrefix + strconv.Itoa(i)
		}
	}
	s.remotes = append(s.remotes, &remote{config: config, store: s, gate: make(chan struct{}, 1)})
	return remoteNamePrefix + strconv.Itoa(len(s.remotes)-1)
}

func (s *Store) remoteOf(name string) *remote {
	s.mu.Lock()
	defer s.mu.Unlock()
	if strings.HasPrefix(name, openedNamePrefix) {
		return s.opened.byName[name]
	}
	digits, ok := strings.CutPrefix(name, remoteNamePrefix)
	index, err := strconv.Atoi(digits)
	if !ok || err != nil || index < 0 || index >= len(s.remotes) || strconv.Itoa(index) != digits {
		return nil
	}
	return s.remotes[index]
}

func (r *remote) ready() *bucket.Store {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.proved
}

func (r *remote) drop() *bucket.Store {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.dropped = true
	return r.proved
}

func (r *remote) bucket(ctx context.Context) (*bucket.Store, error) {
	if store := r.ready(); store != nil {
		return store, nil
	}
	select {
	case r.gate <- struct{}{}:
		defer func() { <-r.gate }()
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	if store := r.ready(); store != nil {
		return store, nil
	}
	options, timing := r.store.options, r.store.timing
	if r.failures > 0 && options.Now().Before(r.retryAt) {
		traceProof(ctx, r, "refused", options.Now(), r.retryAt.Sub(options.Now()), r.refusal)
		return nil, r.refusal
	}
	began := options.Now()
	store, err := r.prove(ctx)
	if err == nil {
		traceProof(ctx, r, "proved", began, 0, nil)
		r.mu.Lock()
		r.proved = store
		dropped := r.dropped
		r.mu.Unlock()
		if dropped {
			_ = store.Close()
		}
		return store, nil
	}
	if ctx.Err() != nil {
		traceProof(ctx, r, "abandoned", began, 0, ctx.Err())
		return nil, ctx.Err()
	}
	wait := min(timing.retryFirst<<min(r.failures, 10), timing.retryMax)
	r.failures++
	r.retryAt = options.Now().Add(wait)
	r.refusal = shortError(r.config.Binding, err)
	traceProof(ctx, r, "failed", began, wait, err)
	options.LogOf(r.config.App).Warn("R2 remote bucket unavailable", "binding", logline.Display(r.config.Binding), "bucket", logline.Display(r.config.Bucket),
		"failures", r.failures, "retry_in_ms", wait.Milliseconds(), logline.Error(err))
	return nil, r.refusal
}

func (r *remote) prove(ctx context.Context) (*bucket.Store, error) {
	store, err := r.store.options.Open(ctx, r.config)
	if err != nil {
		return nil, err
	}
	store = store.LogTo(r.store.options.LogOf(r.config.App))
	bound := r.store.timing.proof
	ctx, cancel := context.WithTimeout(ctx, bound)
	defer cancel()
	if _, err := store.ListBlobs(ctx, "", "", 1, ""); err != nil {
		_ = store.Close()
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			err = &noAnswer{text: fmt.Sprintf("no answer within %d ms", bound.Milliseconds()), cause: err}
		}
		return nil, err
	}
	return store, nil
}

type noAnswer struct {
	text  string
	cause error
}

func (e *noAnswer) Error() string { return e.text }
func (e *noAnswer) Unwrap() error { return e.cause }

func (r *remote) failed(err error) error {
	options := r.store.options
	now := options.Now()
	r.mu.Lock()
	log := r.logged.IsZero() || now.Sub(r.logged) >= r.store.timing.logEvery
	if log {
		r.logged = now
	}
	r.mu.Unlock()
	if log {
		options.LogOf(r.config.App).Warn("R2 remote bucket op failed",
			"binding", logline.Display(r.config.Binding), "bucket", logline.Display(r.config.Bucket), logline.Error(err))
	}
	return shortError(r.config.Binding, err)
}

type shortBody struct {
	io.ReadCloser
	remote *remote
	closed atomic.Bool
}

func (b *shortBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	switch {
	case err == nil || outcome.Ended(err):
	case b.closed.Load() || errors.Is(err, context.Canceled):
		err = shortError(b.remote.config.Binding, err)
	default:
		err = b.remote.failed(err)
	}
	return n, err
}

func (b *shortBody) Close() error {
	b.closed.Store(true)
	return b.ReadCloser.Close()
}

func shortError(binding string, err error) error {
	return errors.New(shortText(binding, failureName(err)))
}

func failureName(err error) string {
	var own *bucket.Error
	if errors.As(err, &own) {
		if own.Op != "head" && own.Code != "UnknownError" && isCode(own.Code) {
			return own.Code
		}
		switch own.Kind {
		case bucket.KindPermissionDenied:
			return "AccessDenied"
		case bucket.KindUnauthenticated:
			return "Unauthenticated"
		case bucket.KindPrecondition:
			return "PreconditionFailed"
		case bucket.KindNotFound:
			return "NotFound"
		case bucket.KindNoBucket:
			return "NoSuchBucket"
		case bucket.KindOther, bucket.KindAlreadyExists, bucket.KindNotModified, bucket.KindInvalidKey,
			bucket.KindNotSupported, bucket.KindConfig, bucket.KindNotSent, bucket.KindNoToken, bucket.KindInvalidRange:
		}
	}
	var timeout net.Error
	var certificate *tls.CertificateVerificationError
	var denied *dial.Denied
	switch {
	case errors.As(err, &denied):
		return "egress policy refused"
	case errors.Is(err, context.DeadlineExceeded) || errors.As(err, &timeout) && timeout.Timeout():
		return "timeout"
	case errors.As(err, &certificate):
		return "TLS failure"
	}
	contains := func(text string) bool { return strings.Contains(err.Error(), text) }
	switch {
	case strings.HasPrefix(err.Error(), "no answer within") || contains("timed out") || contains("no body bytes for"):
		return "timeout"
	case contains("certificate") || contains("TLS") || contains("tls"):
		return "TLS failure"
	case contains("onnect"):
		return "cannot connect"
	}
	return "unavailable"
}

func isCode(code string) bool {
	if code == "" || len(code) > 64 {
		return false
	}
	for _, c := range []byte(code) {
		if (c < '0' || c > '9') && (c < 'a' || c > 'z') && (c < 'A' || c > 'Z') {
			return false
		}
	}
	return true
}

func shortText(binding, name string) string {
	text := "R2 bucket " + binding + ": " + name + " (details in the node log)"
	if len(text) > errorTextMax {
		end := errorTextMax
		for !utf8.RuneStart(text[end]) {
			end--
		}
		text = text[:end]
	}
	return text
}
