package worker

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
	"github.com/Cell-Objects/mitosis-go/go/internal/r2"
)

type Limits struct {
	Flow, WorkerFlow                      int64
	Backlog, WorkerBacklog, UploadBacklog int64
	Reads, WorkerReads                    int64
	Uploads, WorkerUploads                int64
	Idle                                  time.Duration
	Stall                                 time.Duration
}

func DefaultLimits() Limits {
	return Limits{
		Flow: 512 << 20, WorkerFlow: 256 << 20,
		Backlog: 512 << 20, WorkerBacklog: 256 << 20, UploadBacklog: 256 << 20,
		Reads: 2048, WorkerReads: 512,
		Uploads: 16384, WorkerUploads: 1024,
		Idle: time.Hour, Stall: time.Minute,
	}
}

func (l Limits) withDefaults() Limits {
	d := DefaultLimits()
	for _, field := range []struct{ value, standard *int64 }{
		{&l.Flow, &d.Flow}, {&l.WorkerFlow, &d.WorkerFlow}, {&l.Backlog, &d.Backlog},
		{&l.WorkerBacklog, &d.WorkerBacklog}, {&l.UploadBacklog, &d.UploadBacklog}, {&l.Reads, &d.Reads},
		{&l.WorkerReads, &d.WorkerReads}, {&l.Uploads, &d.Uploads}, {&l.WorkerUploads, &d.WorkerUploads},
	} {
		if *field.value <= 0 {
			*field.value = *field.standard
		}
	}
	if l.Idle <= 0 {
		l.Idle = d.Idle
	}
	if l.Stall <= 0 {
		l.Stall = d.Stall
	}
	return l
}

type Options struct {
	Limits Limits
	Logger *slog.Logger
	Now    func() time.Time `optional:"the system's clock"`
	Random func() uint64    `optional:"the system's random numbers"`
}

type Caller struct {
	Worker     string
	Buckets    map[string]bool
	Openers    map[string]bool
	Generation uint64
	Tenant     string
}

type Service struct {
	store                         *r2.Store
	options                       Options
	limits                        Limits
	flow, backlog, reads, openCap *pool

	mu       sync.Mutex
	uploads  map[uint64]*upload
	readings map[*reading]bool
	closing  bool
	writes   int
	quiet    chan struct{}
	ending   context.Context
	end      context.CancelCauseFunc
}

func New(store *r2.Store, options Options) *Service {
	if options.Logger == nil {
		options.Logger = slog.Default()
	}
	if options.Now == nil {
		options.Now = time.Now
	}
	if options.Random == nil {
		options.Random = func() uint64 {
			var b [8]byte
			_, _ = rand.Read(b[:])
			return binary.LittleEndian.Uint64(b[:])
		}
	}
	l := options.Limits.withDefaults()
	ending, end := context.WithCancelCause(context.Background())
	return &Service{
		store: store, options: options, limits: l,
		flow: newPool(l.Flow, l.WorkerFlow), backlog: newPool(l.Backlog, l.WorkerBacklog),
		reads: newPool(l.Reads, l.WorkerReads), openCap: newPool(l.Uploads, l.WorkerUploads),
		uploads: map[uint64]*upload{}, readings: map[*reading]bool{}, quiet: make(chan struct{}),
		ending: ending, end: end,
	}
}

func (s *Service) writing(ctx context.Context) (context.Context, func(), error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closing {
		return nil, nil, ErrClosing
	}
	s.writes++
	ctx, cancel := context.WithCancelCause(ctx)
	stop := context.AfterFunc(s.ending, func() { cancel(ErrClosing) })
	return ctx, func() {
		stop()
		cancel(nil)
		s.mu.Lock()
		defer s.mu.Unlock()
		if s.writes--; s.writes == 0 && s.closing {
			close(s.quiet)
		}
	}, nil
}

func (s *Service) storing(ctx context.Context) (context.Context, func()) {
	ctx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	stop := context.AfterFunc(s.ending, cancel)
	return ctx, func() { stop(); cancel() }
}

const closeBound = 30 * time.Second

func (s *Service) Close(ctx context.Context) int {
	s.mu.Lock()
	if !s.closing {
		s.closing = true
		if s.writes == 0 {
			close(s.quiet)
		}
	}
	s.mu.Unlock()
	select {
	case <-s.quiet:
	case <-ctx.Done():
		s.end(ErrClosing)
		<-s.quiet
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), closeBound)
	defer cancel()
	s.discard(ctx, s.matching(func(*upload) bool { return true }))
	failed := s.store.RetryAborts(ctx)
	return failed + len(s.matching(func(*upload) bool { return true }))
}

func (s *Service) matching(pick func(*upload) bool) []*upload {
	s.mu.Lock()
	defer s.mu.Unlock()
	var found []*upload
	for _, u := range s.uploads {
		if pick(u) {
			found = append(found, u)
		}
	}
	return found
}

const (
	maxOptions = 64 << 10
	maxKey     = 1024
	maxDelete  = 1000
)

func check(c Caller, bucket *string, keys ...string) error {
	if !c.Buckets[*bucket] {
		return fmt.Errorf("this deployment binds no R2 bucket %q", *bucket)
	}
	if c.Tenant != "" {
		switch {
		case r2.NodeBucket(*bucket):
		case strings.HasPrefix(*bucket, "@"):
			return fmt.Errorf("this deployment binds no R2 bucket %q", *bucket)
		default:
			*bucket = r2.TenantBucket(c.Tenant, *bucket)
		}
	}
	for _, key := range keys {
		if len(key) == 0 || len(key) > maxKey {
			return fmt.Errorf("an R2 key is 1 to %d bytes, not %d", maxKey, len(key))
		}
	}
	return nil
}

func decode(what string, options []byte, into any) error {
	switch {
	case len(options) == 0:
		return nil
	case len(options) > maxOptions:
		return fmt.Errorf("invalid R2 %s options: %d bytes, and %d at most", what, len(options), maxOptions)
	}
	if err := json.Unmarshal(options, into); err != nil {
		return fmt.Errorf("invalid R2 %s options: %w", what, err)
	}
	return nil
}

type answer struct {
	State  string     `json:"state"`
	Object *r2.Object `json:"object,omitempty"`
}

func (s *Service) Open(c Caller, opener string, config r2.RemoteConfig) (string, error) {
	if !c.Openers[opener] {
		return "", fmt.Errorf("this deployment has no R2 remote opener %q", opener)
	}
	config.App = c.Tenant
	return s.store.Open(c.Generation, config)
}

func (s *Service) Head(ctx context.Context, c Caller, bucket, key string) ([]byte, error) {
	if err := check(c, &bucket, key); err != nil {
		return nil, err
	}
	object, found, err := outcome.Get(s.store.Head(ctx, bucket, key))
	switch {
	case err != nil:
		return nil, err
	case !found:
		return json.Marshal(answer{State: "miss"})
	}
	return json.Marshal(answer{"hit", &object})
}

func (s *Service) Get(ctx context.Context, c Caller, bucket, key string, options []byte) (result []byte, body *Body, err error) {
	var request r2.GetRequest
	if err := check(c, &bucket, key); err != nil {
		return nil, nil, err
	}
	if err := decode("get", options, &request); err != nil {
		return nil, nil, err
	}
	slot, ok := s.reads.try(c.Worker, 1)
	if !ok {
		return nil, nil, fmt.Errorf("%w: too many object bodies are open and unread", ErrLimit)
	}
	life, cancel := context.WithCancel(context.WithoutCancel(ctx))
	after := func() { cancel(); slot.release() }
	stop := context.AfterFunc(ctx, cancel)
	read, found, err := outcome.Get(s.store.Get(life, bucket, key, request))
	if !stop() && err == nil {
		err = context.Cause(ctx)
	}
	if err == nil && read.Body != nil {
		body = &Body{Length: int64(read.Object.Range.Length), body: read.Body, after: after}
		if result, err = json.Marshal(answer{"hit", &read.Object}); err != nil {
			body.Close()
			return nil, nil, err
		}
		return result, body, nil
	}
	if read.Body != nil {
		_ = read.Body.Close()
	}
	after()
	switch {
	case err != nil:
		return nil, nil, err
	case !found:
		result, err = json.Marshal(answer{State: "miss"})
	default:
		result, err = json.Marshal(answer{"unmet", &read.Object})
	}
	return result, nil, err
}

func (s *Service) List(ctx context.Context, c Caller, bucket string, options []byte) ([]byte, error) {
	var request r2.ListRequest
	if err := check(c, &bucket); err != nil {
		return nil, err
	}
	if err := decode("list", options, &request); err != nil {
		return nil, err
	}
	page, err := s.store.List(ctx, bucket, request)
	if err != nil {
		return nil, err
	}
	return json.Marshal(page)
}

func (s *Service) Delete(ctx context.Context, c Caller, bucket string, keys []string, ticket Ticket) error {
	if err := check(c, &bucket, keys...); err != nil {
		return err
	}
	if len(keys) > maxDelete {
		return fmt.Errorf("R2 delete takes at most %d keys, not %d", maxDelete, len(keys))
	}
	ctx, done, err := s.writing(ctx)
	if err != nil {
		return err
	}
	defer done()
	if err := prove(ctx, ticket); err != nil {
		return err
	}
	return s.store.Delete(ctx, bucket, keys)
}

func (s *Service) Put(ctx context.Context, c Caller, bucket, key string, options []byte, body Payload, ticket Ticket) ([]byte, error) {
	put, read, err := s.put(ctx, c, bucket, key, options, body, ticket)
	if err != nil {
		if body.Stream != nil && !read {
			body.Stream.Cancel(err)
		}
		return nil, err
	}
	return json.Marshal(put)
}

func (s *Service) put(ctx context.Context, c Caller, bucket, key string, options []byte, body Payload, ticket Ticket) (put r2.Put, read bool, err error) {
	var request r2.PutRequest
	if err := check(c, &bucket, key); err != nil {
		return put, false, err
	}
	if err := decode("put", options, &request); err != nil {
		return put, false, err
	}
	ctx, done, err := s.writing(ctx)
	if err != nil {
		return put, false, err
	}
	defer done()
	if err := prove(ctx, ticket); err != nil {
		return put, false, err
	}
	if body.Stream == nil {
		put, err = s.store.PutOnce(ctx, bucket, key, body.Inline, request)
		return put, false, err
	}
	if length := body.Stream.Length(); length >= 0 {
		held, err := s.flow.acquire(ctx, c.Worker, length)
		if err != nil {
			return put, false, err
		}
		defer held.release()
		whole := make([]byte, 0, length)
		err = s.take(ctx, body.Stream, held, func(_ context.Context, p []byte) error {
			whole = append(whole, p...)
			return nil
		})
		if err != nil {
			if errors.Is(err, ErrBody) {
				err = fmt.Errorf("R2 put of %s: %w", key, err)
			}
			return put, true, err
		}
		put, err = s.store.PutOnce(ctx, bucket, key, whole, request)
		return put, true, err
	}
	held, err := s.flow.acquire(ctx, c.Worker, r2.Holds(body.Stream.Length()))
	if err != nil {
		return put, false, err
	}
	defer held.release()
	stream, err := s.store.OpenPut(ctx, bucket, key, request)
	if err != nil {
		return put, false, err
	}
	defer stream.Abort(ctx)
	err = s.take(ctx, body.Stream, held, stream.Push)
	if err != nil {
		if errors.Is(err, ErrBody) {
			err = fmt.Errorf("R2 put of %s: %w", key, err)
		}
		return put, true, err
	}
	put, err = stream.Finish(ctx)
	if err != nil && ctx.Err() != nil {
		err = context.Cause(ctx)
	}
	return put, true, err
}
