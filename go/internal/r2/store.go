package r2

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/alarm/fleetclock"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/bucket"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/scope"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
)

const (
	listLimit = 1000
	listHeads = 16
)

type Options struct {
	Fleet   *bucket.Store `optional:"every binding to the fleet's bucket answers with an error"`
	Direct  *bucket.Store `optional:"names are looked up, not served from one bucket (cellobjects r2 --direct)"`
	NoFleet error
	Dial    func(app string) bucket.DialFunc                                      `optional:"a bucket of an application's own can't be opened: nothing says where it may reach"`
	Open    func(ctx context.Context, config RemoteConfig) (*bucket.Store, error) `optional:"OpenRemote of this package"`
	Logger  *slog.Logger
	LogOf   func(app string) *slog.Logger `optional:"Logger gets them too"`
	Now     func() time.Time              `optional:"the system's clock"`
}

type Store struct {
	options Options
	timing  timing
	dates   func() time.Time

	mu        sync.Mutex
	remotes   []*remote
	leftovers []leftover
	opened    openedBuckets
}

func New(options Options) *Store {
	if options.Open == nil {
		dial := options.Dial
		options.Open = func(ctx context.Context, config RemoteConfig) (*bucket.Store, error) {
			var way bucket.DialFunc
			if dial != nil {
				way = dial(config.App)
			}
			return OpenRemote(ctx, config, way)
		}
	}
	if options.NoFleet == nil {
		options.NoFleet = errors.New("R2 bindings need a fleet bucket: start cellobjects with --bucket (or CELLOBJECTS_BUCKET)")
	}
	if options.Logger == nil {
		options.Logger = slog.Default()
	}
	if options.LogOf == nil {
		options.LogOf = func(string) *slog.Logger { return options.Logger }
	}
	dates := options.Now
	if options.Now == nil {
		options.Now, dates = time.Now, fleetclock.Now
	}
	return &Store{options: options, timing: liveTiming, dates: dates}
}

func blobKey(bucketName, key string) string { return "r2/" + bucketName + "/" + key }

type target struct {
	store  *bucket.Store
	scope  string
	remote *remote
}

const tenantNamePrefix = "@tenant/"

func TenantBucket(app, bucket string) string {
	if app == "" {
		return bucket
	}
	return tenantNamePrefix + app + "/" + bucket
}

func NodeBucket(name string) bool {
	return strings.HasPrefix(name, remoteNamePrefix) || strings.HasPrefix(name, openedNamePrefix)
}

func (s *Store) target(ctx context.Context, bucketName string) (target, error) {
	if rest, tenant := strings.CutPrefix(bucketName, tenantNamePrefix); tenant {
		key, name, _ := strings.Cut(rest, "/")
		app, err := scope.AppOf(key)
		if err != nil || name == "" || strings.Contains(name, "/") {
			return target{}, fmt.Errorf("R2 bucket %s is not an app's", strconv.Quote(bucketName))
		}
		if s.options.Fleet == nil {
			return target{}, s.options.NoFleet
		}
		return target{store: s.options.Fleet, scope: app.Folder() + blobKey(name, "")}, nil
	}
	if s.options.Direct != nil {
		return target{store: s.options.Direct}, nil
	}
	if !strings.HasPrefix(bucketName, remoteNamePrefix) && !strings.HasPrefix(bucketName, openedNamePrefix) {
		if s.options.Fleet == nil {
			return target{}, s.options.NoFleet
		}
		return target{store: s.options.Fleet, scope: blobKey(bucketName, "")}, nil
	}
	remote := s.remoteOf(bucketName)
	if remote == nil {
		return target{}, fmt.Errorf("R2 bucket %s is not registered on this node", strconv.Quote(bucketName))
	}
	store, err := remote.bucket(ctx)
	if err != nil {
		return target{}, err
	}
	return target{store: store, remote: remote}, nil
}

type opError struct {
	text  string
	cause error
}

func (e *opError) Error() string { return e.text }
func (e *opError) Unwrap() error { return e.cause }

func (t *target) failed(err error) error {
	if refused, ok := errors.AsType[*bucket.Error](err); ok && refused.Kind == bucket.KindInvalidKey {
		return &opError{text: refused.Err.Error(), cause: err}
	}
	if t.remote != nil {
		return t.remote.failed(err)
	}
	var own *bucket.Error
	cause := errors.Unwrap(err)
	if cause == nil || !errors.As(cause, &own) {
		return err
	}
	return &opError{text: strings.TrimSuffix(err.Error(), ": "+cause.Error()), cause: cause}
}

func (t *target) failedIn(context string, err error) error {
	err = fmt.Errorf("%s: %w", context, err)
	if t.remote != nil {
		return t.remote.failed(err)
	}
	return err
}

func (s *Store) Head(ctx context.Context, bucketName, key string) outcome.Read[Object] {
	var err error

	to, err := s.target(ctx, bucketName)
	if err != nil {
		return outcome.FromLookup[Object](Object{}, false, err)
	}
	switch read := classify(to.store.HeadBlob(ctx, to.scope+key)).(type) {
	case outcome.Found[bucket.Meta]:
		return outcome.Found[Object]{Value: NewObject(key, &read.Value, nil)}
	case outcome.Absent[bucket.Meta]:
		return outcome.Absent[Object]{}
	case outcome.Failed[bucket.Meta]:
		return outcome.Failed[Object]{Err: to.failed(read.Err)}
	}
	return outcome.FromLookup[Object](Object{}, false, outcome.ErrNoOutcome)
}

func classify(meta bucket.Meta, err error) outcome.Read[bucket.Meta] {
	return bucket.Classify(meta, "", err)
}

type Read struct {
	Object Object
	Body   io.ReadCloser
}

func (s *Store) Get(ctx context.Context, bucketName, key string, request GetRequest) outcome.Read[Read] {
	to, err := s.target(ctx, bucketName)
	if err != nil {
		return outcome.Failed[Read]{Err: err}
	}
	read, found, err := outcome.Get(to.store.GetBlobStreamed(ctx, to.scope+key, request.Range.Blob(), request.OnlyIf.Conditions()))
	switch {
	case err != nil:
		return outcome.Failed[Read]{Err: to.failed(err)}
	case !found:
		return outcome.Absent[Read]{}
	case read.Unmet != nil:
		return outcome.Found[Read]{Value: Read{Object: NewObject(key, read.Unmet, nil)}, Token: read.Unmet.Token}
	}
	hit := read.Object
	body := hit.Body
	if to.remote != nil {
		body = &shortBody{ReadCloser: body, remote: to.remote}
	} else {
		label := fmt.Sprintf("read body %s://%s/%s", to.store.Scheme(), to.store.Name(), to.store.Prefix()+to.scope+key)
		body = &labelledBody{ReadCloser: body, label: label}
	}
	served := &ObjectRange{Offset: hit.Offset, Length: hit.Length}
	return outcome.Found[Read]{Value: Read{Object: NewObject(key, &hit.Meta, served), Body: body}, Token: hit.Meta.Token}
}

type labelledBody struct {
	io.ReadCloser
	label string
}

func (b *labelledBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	if err == nil || err == io.EOF {
		return n, err
	}
	cause := err
	var own *bucket.Error
	if errors.As(err, &own) && own.Op == "read body" && own.Err != nil {
		cause = own.Err
	}
	return n, &opError{text: b.label + ": " + cause.Error(), cause: err}
}

func (s *Store) Delete(ctx context.Context, bucketName string, keys []string) error {
	to, err := s.target(ctx, bucketName)
	if err != nil {
		return err
	}
	scoped := make([]string, len(keys))
	for i, key := range keys {
		scoped[i] = to.scope + key
	}
	if gone := to.store.DeleteBlobs(ctx, scoped); gone != len(keys) {
		return fmt.Errorf("R2 delete removed %d of %d keys; the rest failed", gone, len(keys))
	}
	return nil
}

type Page struct {
	Cursor    *string  `json:"cursor"`
	Objects   []Object `json:"objects"`
	Prefixes  []string `json:"prefixes"`
	Truncated bool     `json:"truncated"`
}

func (s *Store) List(ctx context.Context, bucketName string, request ListRequest) (Page, error) {
	to, err := s.target(ctx, bucketName)
	if err != nil {
		return Page{}, err
	}
	limit := listLimit
	if request.Limit > 0 {
		limit = int(min(request.Limit, listLimit))
	}
	after := request.Cursor
	if after == "" {
		after = request.StartAfter
	}
	if after != "" {
		after = to.scope + after
	}
	prefix := to.scope + request.Prefix
	listed, err := to.store.ListBlobs(ctx, prefix, after, limit, request.Delimiter)
	if err != nil {
		return Page{}, to.failedList(prefix, err)
	}
	unscope := func(key string) string { return strings.TrimPrefix(key, to.scope) }
	page := Page{
		Objects:   make([]Object, 0, len(listed.Objects)),
		Prefixes:  make([]string, 0, len(listed.Prefixes)),
		Truncated: listed.Truncated,
	}
	if listed.Truncated {
		cursor := unscope(listed.Cursor)
		page.Cursor = &cursor
	}
	for _, prefix := range listed.Prefixes {
		page.Prefixes = append(page.Prefixes, unscope(prefix))
	}
	if !request.Include {
		for i := range listed.Objects {
			page.Objects = append(page.Objects, NewObject(unscope(listed.Objects[i].Key), &listed.Objects[i], nil))
		}
		return page, nil
	}
	for i, read := range heads(ctx, to.store, listed.Objects) {
		switch read := read.(type) {
		case outcome.Found[bucket.Meta]:
			page.Objects = append(page.Objects, NewObject(unscope(listed.Objects[i].Key), &read.Value, nil))
		case outcome.Absent[bucket.Meta]:
		case outcome.Failed[bucket.Meta]:
			return Page{}, to.failed(read.Err)
		}
	}
	return page, nil
}

func (t *target) failedList(prefix string, err error) error {
	if t.remote != nil {
		return t.failed(err)
	}
	place := t.store.Prefix() + prefix[:max(strings.LastIndexByte(prefix, '/'), 0)]
	var own *bucket.Error
	if errors.As(err, &own) && own.Kind == bucket.KindInvalidKey {
		place = own.Key + ": the key is not UTF-8"
	}
	return &opError{text: fmt.Sprintf("list %s://%s/%s", t.store.Scheme(), t.store.Name(), place), cause: err}
}

func heads(ctx context.Context, store *bucket.Store, objects []bucket.Meta) []outcome.Read[bucket.Meta] {
	reads := make([]outcome.Read[bucket.Meta], len(objects))
	var wait sync.WaitGroup
	slots := make(chan struct{}, listHeads)
	for i := range objects {
		slots <- struct{}{}
		wait.Go(func() {
			defer func() { <-slots }()
			reads[i] = classify(store.HeadBlob(ctx, objects[i].Key))
		})
	}
	wait.Wait()
	return reads
}
