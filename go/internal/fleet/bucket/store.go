package bucket

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/alarm/fleetclock"
	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
)

type StoreOptions struct {
	Prefix               string
	Timeouts             Timeouts
	DisableResumingReads bool
	Resume               ResumeOptions
	Logger               *slog.Logger
	Now                  func() time.Time `optional:"fleetclock.Now"`
	Random               func() uint64    `optional:"crypto/rand"`
}

type Store struct {
	bucket  Bucket
	options StoreOptions
	logger  *slog.Logger
}

func NewStore(b Bucket, o StoreOptions) (*Store, error) {
	if err := ValidatePrefix(o.Prefix); err != nil {
		return nil, err
	}
	if o.Prefix != "" && !strings.HasSuffix(o.Prefix, "/") {
		return nil, configError("a key prefix ends in a slash: %q", o.Prefix)
	}
	o.Timeouts = o.Timeouts.withDefaults()
	if o.Resume.Stall <= 0 {
		o.Resume.Stall = o.Timeouts.Stall
	}
	if o.Now == nil {
		o.Now = fleetclock.Now
	}
	if o.Random == nil {
		o.Random = func() uint64 {
			var b [8]byte
			rand.Read(b[:])
			return binary.LittleEndian.Uint64(b[:])
		}
	}
	logger := o.Logger
	if logger == nil {
		logger = slog.Default()
	}
	if o.Resume.Logger == nil {
		o.Resume.Logger = logger
	}
	return &Store{bucket: traced(b), options: o, logger: logger}, nil
}

func (s *Store) LogTo(log *slog.Logger) *Store {
	other := *s
	other.logger, other.options.Logger, other.options.Resume.Logger = log, log, log
	return &other
}

func (s *Store) Under(folder string) (*Store, error) {
	options := s.options
	options.Prefix += folder
	return NewStore(s.bucket, options)
}

func (s *Store) Bucket() Bucket { return s.bucket }

func (s *Store) Backend() Backend { return s.bucket.Backend() }

func (s *Store) Scheme() string { return s.bucket.Backend().Scheme() }

func (s *Store) Name() string { return s.bucket.Name() }

func (s *Store) Prefix() string { return s.options.Prefix }

func (s *Store) Close() error { return s.bucket.Close() }

func (s *Store) key(key string) string { return s.options.Prefix + key }

func (s *Store) unkey(key string) string { return strings.TrimPrefix(key, s.options.Prefix) }

func (s *Store) path(key string) string { return CoordPath(s.key(key)) }

func (s *Store) dir(prefix string) string {
	path := CoordPath(s.key(strings.TrimRight(prefix, "/")))
	if path == "" {
		return ""
	}
	return path + "/"
}

func (s *Store) wrap(verb, key string, err error) error {
	return fmt.Errorf("%s %s://%s/%s: %w", verb, s.Scheme(), s.Name(), s.key(key), err)
}

func (s *Store) readAll(ctx context.Context, path string, opts GetOptions) (*Object, []byte, error) {
	ctx, cancel := context.WithTimeout(ctx, s.options.Timeouts.RetryCeiling)
	defer cancel()
	for attempt := 0; ; attempt++ {
		object, err := s.bucket.Get(ctx, path, opts)
		if err != nil {
			return nil, nil, err
		}
		body, err := readBody(object)
		if err == nil {
			return object, body, nil
		}
		if attempt >= s.options.Timeouts.ReadRetries || ctx.Err() != nil ||
			sleepContext(ctx, retryDelay(attempt)) != nil {
			return nil, nil, &bodyFailure{&Error{Kind: KindOther, Op: "read body", Key: path, Err: err}}
		}
	}
}

type bodyFailure struct{ err *Error }

func (f *bodyFailure) Error() string { return f.err.Error() }
func (f *bodyFailure) Unwrap() error { return f.err }

func (f *bodyFailure) labelled(label string) error {
	return &bodyRead{text: label + ": " + f.err.Err.Error(), failure: f}
}

type bodyRead struct {
	text    string
	failure *bodyFailure
}

func (r *bodyRead) Error() string { return r.text }
func (r *bodyRead) Unwrap() error { return r.failure.err.Err }
func (r *bodyRead) As(target any) bool {
	if e, ok := target.(**Error); ok {
		*e = r.failure.err
		return true
	}
	return false
}

func readBody(object *Object) ([]byte, error) {
	defer func() { _ = object.Body.Close() }()
	var out bytes.Buffer
	if object.Length < 1<<26 {
		out.Grow(int(object.Length) + bytes.MinRead)
	}
	if _, err := out.ReadFrom(object.Body); err != nil {
		return nil, err
	}
	if uint64(out.Len()) != object.Length {
		return nil, fmt.Errorf("the body has %d bytes, and the store announced %d", out.Len(), object.Length)
	}
	return out.Bytes(), nil
}

func (s *Store) Get(ctx context.Context, key string) (body []byte, token string, err error) {
	object, body, err := s.readAll(ctx, s.path(key), GetOptions{})
	if failure := (*bodyFailure)(nil); errors.As(err, &failure) {
		return nil, "", failure.labelled(fmt.Sprintf("read body %s://%s/%s", s.Scheme(), s.Name(), s.key(key)))
	}
	if err != nil {
		return nil, "", s.wrap("read", key, err)
	}
	if err := requireToken(s.Backend(), "get", key, object.Meta.Token); err != nil {
		return nil, "", s.wrap("read", key, err)
	}
	return body, object.Meta.Token, nil
}

func (s *Store) Head(ctx context.Context, key string) (size uint64, token string, err error) {
	meta, err := s.bucket.Head(ctx, s.path(key))
	if err == nil {
		err = requireToken(s.Backend(), "head", key, meta.Token)
	}
	if err != nil {
		return 0, "", s.wrap("head", key, err)
	}
	return meta.Size, meta.Token, nil
}

type ObjectMetadata struct {
	Size     uint64
	Value    string
	HasValue bool
}

func (s *Store) HeadWithMeta(ctx context.Context, key, name string) outcome.Read[ObjectMetadata] {
	meta, err := s.bucket.Head(ctx, s.path(key))
	if err != nil {
		return Classify(ObjectMetadata{}, "", s.wrap("head", key, err))
	}
	value, ok := meta.Attributes.MetadataValue(name)
	return outcome.Found[ObjectMetadata]{Value: ObjectMetadata{Size: meta.Size, Value: value, HasValue: ok}, Token: meta.Token}
}

func (s *Store) Put(ctx context.Context, key string, body []byte) error {
	return s.PutWithMeta(ctx, key, body, nil)
}

func (s *Store) PutWithMeta(ctx context.Context, key string, body []byte, metadata []MetadataEntry) error {
	attributes := Attributes{Metadata: metadata}.spelledFor(s.Backend())
	_, err := s.put(ctx, s.path(key), body, PutOptions{Attributes: attributes})
	if err != nil && KindOf(err) != KindNoToken {
		return s.wrap("write", key, err)
	}
	return nil
}

type Precondition struct {
	token string
	match bool
}

func IfAbsent() Precondition { return Precondition{} }

func IfToken(token string) Precondition { return Precondition{token: token, match: true} }

const conflictRetries = 4

func (s *Store) put(ctx context.Context, path string, body []byte, opts PutOptions) (PutResult, error) {
	for attempt := 1; ; attempt++ {
		result, err := s.bucket.Put(ctx, path, body, opts)
		if attempt > conflictRetries || !IsTransientConflict(err) {
			return result, err
		}
		wait := time.NewTimer(time.Duration(20*attempt) * time.Millisecond)
		select {
		case <-ctx.Done():
			wait.Stop()
			return result, err
		case <-wait.C:
		}
	}
}

func (s *Store) PutCAS(ctx context.Context, key string, body []byte, condition Precondition) outcome.Write {
	opts := PutOptions{Mode: Create}
	if condition.match {
		opts = PutOptions{Mode: Update, Token: condition.token}
		if condition.token == "" {
			return outcome.NotApplied{Err: s.wrap("conditional write", key, emptyToken(key))}
		}
	}
	result, err := s.put(ctx, s.path(key), body, opts)
	if err == nil {
		err = requireToken(s.Backend(), "put", key, result.Token)
	}
	switch did := ClassifyCAS(result.Token, err).(type) {
	case outcome.Applied:
		return did
	case outcome.Rejected:
		return outcome.Rejected{Err: s.wrap("conditional write", key, err)}
	case outcome.NotApplied:
		return outcome.NotApplied{Err: s.wrap("conditional write", key, err)}
	case outcome.Ambiguous:
	}
	verb := "may have committed"
	if KindOf(err) == KindNoToken {
		verb = "applied without a CAS token"
	}
	return outcome.Ambiguous{Err: fmt.Errorf("conditional write %s://%s/%s %s: %w", s.Scheme(), s.Name(), s.key(key), verb, err)}
}

func (s *Store) Delete(ctx context.Context, key string) error {
	if err := s.bucket.Delete(ctx, s.path(key)); err != nil && !IsNotFound(err) {
		return s.wrap("delete", key, err)
	}
	return nil
}

func (s *Store) DeleteMany(ctx context.Context, keys []string) []string {
	paths := make([]string, len(keys))
	for i, key := range keys {
		paths[i] = s.path(key)
	}
	gone := s.deletePaths(ctx, paths)
	for i := range gone {
		gone[i] = s.unkey(gone[i])
	}
	return gone
}

func (s *Store) deletePaths(ctx context.Context, paths []string) []string {
	gone, err := s.bucket.DeleteMany(ctx, paths)
	if err != nil {
		for _, failure := range eachFailure(err) {
			s.logger.Warn("batched delete left a key for the next pass", logline.Error(failure))
		}
	}
	return gone
}

func (s *Store) Copy(ctx context.Context, from, to string, opts CopyOptions) error {
	if err := s.bucket.Copy(ctx, s.path(from), s.path(to), opts); err != nil {
		return s.wrap("copy "+s.key(from)+" to", to, err)
	}
	return nil
}

func (s *Store) each(ctx context.Context, opts ListOptions, fn func(page ListPage) bool) error {
	for {
		page, err := s.bucket.List(ctx, opts)
		if err != nil {
			return err
		}
		if !fn(page) || page.NextToken == "" {
			return nil
		}
		if page.NextToken == opts.Token {
			return &Error{Kind: KindOther, Op: "list", Key: opts.Prefix,
				Err: errors.New("the store answered the same continuation token twice")}
		}
		opts.Token = page.NextToken
		opts.StartAfter = ""
	}
}

func (s *Store) List(ctx context.Context, prefix string) ([]Meta, error) {
	var objects []Meta
	err := s.each(ctx, ListOptions{Prefix: s.dir(prefix)}, func(page ListPage) bool {
		for _, object := range page.Objects {
			object.Key = s.unkey(object.Key)
			objects = append(objects, object)
		}
		return true
	})
	if err != nil {
		return nil, s.wrap("list", prefix, err)
	}
	return objects, nil
}

func (s *Store) ListAny(ctx context.Context, prefix string) (bool, error) {
	found := false
	err := s.each(ctx, ListOptions{Prefix: s.dir(prefix), Limit: 1}, func(page ListPage) bool {
		found = len(page.Objects) > 0
		return !found
	})
	if err != nil {
		return false, s.wrap("list", prefix, err)
	}
	return found, nil
}

func (s *Store) ObjectsPage(ctx context.Context, prefix, pageToken string, limit int) (objects []Meta, nextToken string, err error) {
	raw := s.options.Prefix
	if prefix != "" {
		raw = s.key(strings.TrimRight(prefix, "/") + "/")
	}
	page, err := s.bucket.List(ctx, ListOptions{Prefix: raw, Token: pageToken, Limit: limit})
	if err != nil {
		return nil, "", s.wrap("list", prefix, err)
	}
	for i := range page.Objects {
		page.Objects[i].Key = s.unkey(page.Objects[i].Key)
	}
	return page.Objects, page.NextToken, nil
}

func (s *Store) CommonPrefixesPage(ctx context.Context, prefix, startAfter, pageToken string, limit int) (children []string, nextToken string, err error) {
	opts := ListOptions{Prefix: s.key(prefix), Delimiter: "/", Token: pageToken, Limit: limit}
	if startAfter != "" {
		if s.Backend() == BackendAzure {
			return nil, "", &Error{Kind: KindNotSupported, Op: "list", Key: prefix,
				Err: errors.New("az:// cannot resume a listing by name, because Azure listing has no " +
					"start-after; drop --after and list the whole container")}
		}
		opts.StartAfter = s.key(startAfter + "/")
	}
	page, err := s.bucket.List(ctx, opts)
	if err != nil {
		return nil, "", s.wrap("list", prefix, err)
	}
	for _, child := range page.Prefixes {
		children = append(children, s.unkey(strings.TrimSuffix(child, "/")))
	}
	return children, page.NextToken, nil
}

func (s *Store) CommonPrefixes(ctx context.Context, prefix string) ([]string, error) {
	var children []string
	err := s.each(ctx, ListOptions{Prefix: s.dir(prefix), Delimiter: "/"}, func(page ListPage) bool {
		for _, child := range page.Prefixes {
			child = s.unkey(strings.TrimSuffix(child, "/"))
			if n := len(children); n == 0 || children[n-1] != child {
				children = append(children, child)
			}
		}
		return true
	})
	if err != nil {
		return nil, s.wrap("list", prefix, err)
	}
	return children, nil
}

func (s *Store) Validate(ctx context.Context) error {
	if _, err := s.bucket.List(ctx, ListOptions{Prefix: s.options.Prefix, Limit: 1}); err != nil {
		return fmt.Errorf("validate %s://%s: %w", s.Scheme(), s.Name(), err)
	}
	return nil
}

func (s *Store) PutStream(ctx context.Context, key string, r io.Reader, attributes Attributes) (PutResult, error) {
	result, err := s.putStream(ctx, s.path(key), r, attributes)
	if err != nil {
		return PutResult{}, s.wrap("write", key, err)
	}
	return result, nil
}

const streamPart = 8 << 20

func fill(r io.Reader, part []byte) (n int, ended bool, err error) {
	for n < len(part) {
		read, err := r.Read(part[n:])
		n += read
		if outcome.Ended(err) {
			return n, true, nil
		}
		if err != nil {
			return n, false, err
		}
	}
	return n, false, nil
}

func (s *Store) putStream(ctx context.Context, path string, r io.Reader, attributes Attributes) (PutResult, error) {
	attributes = attributes.spelledFor(s.Backend())
	part := make([]byte, streamPart)
	n, ended, err := fill(r, part)
	if err != nil {
		return PutResult{}, &Error{Kind: KindNotSent, Op: "put", Key: path, Err: err}
	}
	if ended {
		return s.bucket.Put(ctx, path, part[:n], PutOptions{Attributes: attributes, Streaming: true})
	}
	upload, err := s.bucket.BeginMultipart(ctx, path, attributes)
	if err != nil {
		return PutResult{}, err
	}
	abort := func(err error) (PutResult, error) {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), s.options.Timeouts.Request)
		defer cancel()
		if aborted := upload.Abort(cleanup); aborted != nil {
			s.logger.Warn("a failed multipart upload could not be aborted", "key", path, logline.Error(aborted))
		}
		return PutResult{}, err
	}
	for n > 0 {
		if err := upload.PutPart(ctx, part[:n]); err != nil {
			return abort(err)
		}
		if ended {
			break
		}
		if n, ended, err = fill(r, part); err != nil {
			return abort(&Error{Kind: KindNotSent, Op: "put", Key: path, Err: err})
		}
	}
	result, err := upload.Complete(ctx)
	if err != nil {
		return abort(err)
	}
	return result, nil
}
