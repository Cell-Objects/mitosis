package bucket

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"sync/atomic"

	"cloud.google.com/go/storage"
	"google.golang.org/api/googleapi"
	"google.golang.org/api/iterator"
	"google.golang.org/api/option"
	htransport "google.golang.org/api/transport/http"

	"github.com/Cell-Objects/mitosis-go/go/internal/policy/config"
)

type GCSOptions struct {
	Bucket   string
	App      string
	Timeouts Timeouts
	Env      Environment `optional:"the process's environment"`

	endpoint string
	noAuth   bool
}

type GCS struct {
	name     string
	timeouts Timeouts
	lanes    [laneCount]*storage.Client
}

func OpenGCS(ctx context.Context, o GCSOptions) (*GCS, error) {
	if o.Bucket == "" {
		return nil, configError("a gs:// bucket needs a name")
	}
	env := o.Env
	if env == nil {
		env = ProcessEnvironment()
	}
	if host := config.String(os.LookupEnv, "STORAGE_EMULATOR_HOST"); host != "" && o.endpoint == "" {
		return nil, configError("a gs:// bucket does not accept STORAGE_EMULATOR_HOST (%q)", host)
	}
	timeouts := o.Timeouts.withDefaults()
	agent := "cellobjects"
	if o.App != "" {
		agent = "cellobjects app/" + o.App
	}
	auth := []option.ClientOption{
		option.WithScopes(storage.ScopeReadWrite),
		option.WithUserAgent(agent),
	}
	switch {
	case o.noAuth:
		auth = append(auth, option.WithoutAuthentication())
	default:
		path := env("GOOGLE_SERVICE_ACCOUNT")
		if path == "" {
			path = env("GOOGLE_SERVICE_ACCOUNT_PATH")
		}
		if path != "" {
			auth = append(auth, option.WithAuthCredentialsFile(option.ServiceAccount, path))
		} else if key := env("GOOGLE_SERVICE_ACCOUNT_KEY"); key != "" {
			auth = append(auth, option.WithAuthCredentialsJSON(option.ServiceAccount, []byte(key)))
		}
	}
	b := &GCS{name: o.Bucket, timeouts: timeouts}
	for l := laneBounded; l < laneCount; l++ {
		client := newHTTPClient(timeouts, l, false)
		transport, err := htransport.NewTransport(ctx, leaving{client.Transport}, auth...)
		if err != nil {
			_ = b.Close()
			return nil, configError("build gcs client: %w", err)
		}
		client.Transport = loginFirst{transport}
		options := []option.ClientOption{option.WithHTTPClient(client), option.WithoutAuthentication()}
		if o.endpoint != "" {
			options = append(options, option.WithEndpoint(o.endpoint))
		}
		sdk, err := storage.NewClient(ctx, options...)
		if err != nil {
			_ = b.Close()
			return nil, configError("build gcs client: %w", err)
		}
		if l == laneCAS || l == laneUpload {
			sdk.SetRetry(storage.WithPolicy(storage.RetryNever), storage.WithMaxAttempts(1))
		} else {
			sdk.SetRetry(storage.WithPolicy(storage.RetryAlways), storage.WithMaxAttempts(1+timeouts.ReadRetries))
		}
		b.lanes[l] = sdk
	}
	return b, nil
}

type loginFirst struct{ http.RoundTripper }

type leftKey struct{}

func (t loginFirst) RoundTrip(r *http.Request) (*http.Response, error) {
	left := new(atomic.Bool)
	response, err := t.RoundTripper.RoundTrip(r.WithContext(context.WithValue(r.Context(), leftKey{}, left)))
	if err != nil && !left.Load() {
		return nil, &Error{Kind: KindNotSent, Op: "get credentials", Err: err}
	}
	return response, err
}

type leaving struct{ http.RoundTripper }

func (t leaving) RoundTrip(r *http.Request) (*http.Response, error) {
	if left, ok := r.Context().Value(leftKey{}).(*atomic.Bool); ok {
		left.Store(true)
	}
	return t.RoundTripper.RoundTrip(r)
}

func gcsError(op, key string, err error) *Error {
	e := &Error{Kind: KindOther, Op: op, Key: key, Err: err}
	var api *googleapi.Error
	var own *Error
	switch {
	case errors.As(err, &own):
		e.Kind = own.Kind
	case errors.Is(err, storage.ErrObjectNotExist):
		e.Kind, e.Status, e.Code = KindNotFound, http.StatusNotFound, "NoSuchKey"
	case errors.Is(err, storage.ErrBucketNotExist):
		e.Kind, e.Status, e.Code = KindNoBucket, http.StatusNotFound, "NoSuchBucket"
	case errors.As(err, &api):
		e.Status = api.Code
		e.Kind = kindForStatus(api.Code)
		if len(api.Errors) > 0 {
			e.Code = api.Errors[0].Reason
		}
	}
	return e
}

func (b *GCS) Backend() Backend { return BackendGCS }
func (b *GCS) Name() string     { return b.name }

func (b *GCS) Close() error {
	var clients []io.Closer
	for _, client := range b.lanes {
		if client != nil {
			clients = append(clients, client)
		}
	}
	return closeAll(clients)
}

func closeAll(closers []io.Closer) error {
	var errs []error
	for _, closer := range closers {
		errs = append(errs, closer.Close())
	}
	return errors.Join(errs...)
}

func (b *GCS) object(l lane, key string) *storage.ObjectHandle {
	return b.lanes[l].Bucket(b.name).Object(key).ReadCompressed(true)
}

func (b *GCS) bounded(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, b.timeouts.RetryCeiling)
}

func gcsMeta(attrs *storage.ObjectAttrs) Meta {
	generation := strconv.FormatInt(attrs.Generation, 10)
	return Meta{
		Key:        attrs.Name,
		Size:       uint64(max(attrs.Size, 0)),
		ETag:       gcsETag(attrs),
		Version:    generation,
		Token:      gcsToken(attrs.Generation),
		ModifiedMs: attrs.Updated.UnixMilli(),
		Attributes: Attributes{
			ContentType:        attrs.ContentType,
			ContentLanguage:    attrs.ContentLanguage,
			ContentDisposition: attrs.ContentDisposition,
			ContentEncoding:    attrs.ContentEncoding,
			CacheControl:       attrs.CacheControl,
			Metadata:           metadataEntries(attrs.Metadata),
		},
	}
}

func gcsToken(generation int64) string {
	if generation == 0 {
		return ""
	}
	return strconv.FormatInt(generation, 10)
}

func gcsETag(attrs *storage.ObjectAttrs) string {
	if len(attrs.MD5) > 0 {
		return `"` + hex.EncodeToString(attrs.MD5) + `"`
	}
	if attrs.Etag != "" {
		return `"` + attrs.Etag + `"`
	}
	return ""
}

func parseGeneration(op, key, token string) (int64, error) {
	generation, err := strconv.ParseInt(token, 10, 64)
	if err != nil || generation <= 0 {
		return 0, &Error{Kind: KindNotSent, Op: op, Key: key,
			Err: fmt.Errorf("the CAS token %q is not an object generation", token)}
	}
	return generation, nil
}

func (b *GCS) Head(ctx context.Context, key string) (Meta, error) {
	ctx, cancel := b.bounded(ctx)
	defer cancel()
	attrs, err := b.object(laneBounded, key).Attrs(ctx)
	if err != nil {
		return Meta{}, gcsError("head", key, err)
	}
	return gcsMeta(attrs), nil
}

func (b *GCS) Get(ctx context.Context, key string, opts GetOptions) (*Object, error) {
	if err := opts.Range.validate(); err != nil {
		return nil, &Error{Kind: KindNotSent, Op: "get", Key: key, Err: err}
	}
	if opts.Range.Kind == RangeSuffix && opts.Range.Length == 0 {
		return nil, &Error{Kind: KindOther, Status: http.StatusRequestedRangeNotSatisfiable, Op: "get", Key: key,
			Err: errors.New("a suffix of zero bytes")}
	}
	const rounds = 5
	for round := 0; ; round++ {
		object, raced, err := b.getOnce(ctx, key, opts)
		if err == nil || !raced || round == rounds-1 {
			return object, err
		}
	}
}

func (b *GCS) getOnce(ctx context.Context, key string, opts GetOptions) (object *Object, raced bool, err error) {
	var pin int64
	if opts.IfToken != "" {
		if pin, err = parseGeneration("get", key, opts.IfToken); err != nil {
			return nil, false, err
		}
	}
	var full *Meta
	if opts.WantAttributes || opts.IfMatch != "" || opts.IfNoneMatch != "" {
		meta, err := b.Head(ctx, key)
		if err != nil {
			return nil, false, err
		}
		if err := checkConditions("get", key, meta.ETag, opts, meta.Token); err != nil {
			return nil, false, err
		}
		full = &meta
		if pin == 0 {
			if pin, err = parseGeneration("get", key, meta.Token); err != nil {
				return nil, false, err
			}
			raced = true
		}
	}

	offset, length := int64(0), int64(-1)
	switch opts.Range.Kind {
	case RangeFrom:
		offset = int64(opts.Range.Offset)
	case RangeBounded:
		offset, length = int64(opts.Range.Offset), int64(opts.Range.Length)
		if length < 0 {
			length = -1
		}
	case RangeSuffix:
		offset = -int64(opts.Range.Length)
	case RangeWhole:
	}
	l := laneBounded
	cancel := context.CancelFunc(func() {})
	if opts.Streaming {
		l = laneStream
		ctx, cancel = context.WithCancel(ctx)
	} else {
		ctx, cancel = b.bounded(ctx)
	}
	handle := b.object(l, key)
	if pin != 0 {
		handle = handle.If(storage.Conditions{GenerationMatch: pin})
	}
	reader, err := handle.NewRangeReader(ctx, offset, length)
	if err != nil {
		cancel()
		e := gcsError("get", key, err)
		return nil, raced && e.Kind == KindPrecondition, e
	}
	object = &Object{
		Meta: Meta{
			Key:        key,
			Size:       uint64(max(reader.Attrs.Size, 0)),
			Version:    gcsToken(reader.Attrs.Generation),
			Token:      gcsToken(reader.Attrs.Generation),
			ModifiedMs: reader.Attrs.LastModified.UnixMilli(),
			Attributes: Attributes{
				ContentType:     reader.Attrs.ContentType,
				ContentEncoding: reader.Attrs.ContentEncoding,
				CacheControl:    reader.Attrs.CacheControl,
			},
		},
		Offset: uint64(max(reader.Attrs.StartOffset, 0)),
		Length: uint64(max(reader.Remain(), 0)),
		Body:   &cancelBody{ReadCloser: reader, cancel: cancel},
	}
	if full != nil {
		size := object.Meta.Size
		object.Meta = *full
		object.Meta.Size = size
	}
	if opts.Range.Kind != RangeWhole {
		start, end, err := opts.Range.resolve(object.Meta.Size)
		if err == nil && (start != object.Offset || end-start != object.Length) {
			err = fmt.Errorf("requested bytes %d..%d, got %d..%d", start, end, object.Offset, object.Offset+object.Length)
		}
		if err != nil {
			_ = object.Body.Close()
			return nil, false, &Error{Kind: KindInvalidRange, Op: "get", Key: key, Err: err}
		}
	}
	return object, false, nil
}

func (b *GCS) Put(ctx context.Context, key string, body []byte, opts PutOptions) (PutResult, error) {
	if err := notSent(ctx, "put", key); err != nil {
		return PutResult{}, err
	}
	l := laneCAS
	if opts.Mode == Overwrite && opts.Streaming {
		l = laneUpload
	} else {
		var cancel context.CancelFunc
		ctx, cancel = b.bounded(ctx)
		defer cancel()
	}
	handle := b.object(l, key)
	switch opts.Mode {
	case Create:
		handle = handle.If(storage.Conditions{DoesNotExist: true})
	case Update:
		generation, err := parseGeneration("put", key, opts.Token)
		if err != nil {
			return PutResult{}, err
		}
		handle = handle.If(storage.Conditions{GenerationMatch: generation})
	case Overwrite:
	}
	var result PutResult
	send := func() error {
		attempt, abandon := context.WithCancel(ctx)
		defer abandon()
		w := handle.NewWriter(attempt)
		w.ChunkSize = 0
		setGCSAttributes(w, opts.Attributes)
		if _, err := w.Write(body); err != nil {
			abandon()
			if closed := w.Close(); closed != nil {
				err = closed
			}
			return gcsError("put", key, err)
		}
		if err := w.Close(); err != nil {
			return gcsError("put", key, err)
		}
		attrs := w.Attrs()
		token := gcsToken(attrs.Generation)
		if err := requireToken(BackendGCS, "put", key, token); err != nil {
			return err
		}
		result = PutResult{Token: token, ETag: gcsETag(attrs), Version: token}
		return nil
	}
	var err error
	if opts.Mode == Overwrite {
		err = retryIdempotent(ctx, b.timeouts, send)
	} else {
		err = send()
	}
	var e *Error
	if opts.Mode == Create && errors.As(err, &e) && e.Kind == KindPrecondition {
		e.Kind = KindAlreadyExists
	}
	return result, err
}

func setGCSAttributes(w *storage.Writer, a Attributes) {
	w.ContentType = a.ContentType
	w.ForceEmptyContentType = a.ContentType == ""
	w.ContentLanguage = a.ContentLanguage
	w.ContentDisposition = a.ContentDisposition
	w.ContentEncoding = a.ContentEncoding
	w.CacheControl = a.CacheControl
	w.Metadata = metadataMap(a.Metadata)
}

func (b *GCS) Delete(ctx context.Context, key string) error {
	ctx, cancel := b.bounded(ctx)
	defer cancel()
	err := b.object(laneBounded, key).Delete(ctx)
	if err == nil || errors.Is(err, storage.ErrObjectNotExist) {
		return nil
	}
	return gcsError("delete", key, err)
}

func (b *GCS) DeleteMany(ctx context.Context, keys []string) ([]string, error) {
	return deleteConcurrently(ctx, keys, b.Delete)
}

func (b *GCS) List(ctx context.Context, opts ListOptions) (ListPage, error) {
	ctx, cancel := b.bounded(ctx)
	defer cancel()
	limit := opts.Limit
	if limit <= 0 || limit > 1000 {
		limit = 1000
	}
	query := &storage.Query{
		Prefix:      opts.Prefix,
		Delimiter:   opts.Delimiter,
		Projection:  storage.ProjectionNoACL,
		StartOffset: opts.StartAfter,
	}
	it := b.lanes[laneBounded].Bucket(b.name).Objects(ctx, query)
	var found []*storage.ObjectAttrs
	next, err := iterator.NewPager(it, limit, opts.Token).NextPage(&found)
	if err != nil {
		return ListPage{}, gcsError("list", opts.Prefix, err)
	}
	page := ListPage{NextToken: next}
	for _, attrs := range found {
		switch {
		case attrs.Prefix != "":
			page.Prefixes = append(page.Prefixes, attrs.Prefix)
		case opts.StartAfter != "" && attrs.Name == opts.StartAfter:
		default:
			meta := gcsMeta(attrs)
			meta.Attributes = Attributes{}
			page.Objects = append(page.Objects, meta)
		}
	}
	return page, nil
}

func (b *GCS) Copy(ctx context.Context, from, to string, opts CopyOptions) error {
	ctx, cancel := b.bounded(ctx)
	defer cancel()
	l := laneBounded
	if opts.IfNotExists {
		l = laneCAS
	}
	target := b.object(l, to)
	if opts.IfNotExists {
		target = target.If(storage.Conditions{DoesNotExist: true})
	}
	if _, err := target.CopierFrom(b.object(l, from)).Run(ctx); err != nil {
		e := gcsError("copy", to, err)
		if opts.IfNotExists && e.Kind == KindPrecondition {
			e.Kind = KindAlreadyExists
		}
		return e
	}
	return nil
}

func (b *GCS) BeginMultipart(ctx context.Context, key string, attributes Attributes) (Multipart, error) {
	if err := notSent(ctx, "multipart", key); err != nil {
		return nil, err
	}
	upload, cancel := context.WithCancel(context.WithoutCancel(ctx))
	w := b.object(laneUpload, key).Retryer(storage.WithPolicy(storage.RetryAlways),
		storage.WithMaxAttempts(1+b.timeouts.ReadRetries)).NewWriter(upload)
	w.ChunkSize = googleapi.DefaultUploadChunkSize
	w.ChunkRetryDeadline = b.timeouts.RetryCeiling
	setGCSAttributes(w, attributes)
	return &gcsMultipart{key: key, w: w, cancel: cancel}, nil
}

type gcsMultipart struct {
	key    string
	w      *storage.Writer
	cancel context.CancelFunc
}

func (u *gcsMultipart) PutPart(ctx context.Context, data []byte) error {
	stop := context.AfterFunc(ctx, u.cancel)
	defer stop()
	if _, err := u.w.Write(data); err != nil {
		return gcsError("part", u.key, err)
	}
	return nil
}

func (u *gcsMultipart) Complete(ctx context.Context) (PutResult, error) {
	stop := context.AfterFunc(ctx, u.cancel)
	defer stop()
	defer u.cancel()
	if err := u.w.Close(); err != nil {
		return PutResult{}, gcsError("complete", u.key, err)
	}
	attrs := u.w.Attrs()
	token := gcsToken(attrs.Generation)
	if err := requireToken(BackendGCS, "complete", u.key, token); err != nil {
		return PutResult{}, err
	}
	return PutResult{Token: token, ETag: gcsETag(attrs), Version: token}, nil
}

func (u *gcsMultipart) Abort(context.Context) error {
	u.cancel()
	_ = u.w.Close()
	return nil
}

func deleteConcurrently(ctx context.Context, keys []string, remove func(context.Context, string) error) ([]string, error) {
	const workers = 16
	errs := make([]error, len(keys))
	slots := make(chan struct{}, workers)
	done := make(chan struct{})
	for i := range keys {
		go func() {
			slots <- struct{}{}
			defer func() { <-slots; done <- struct{}{} }()
			errs[i] = remove(ctx, keys[i])
		}()
	}
	for range keys {
		<-done
	}
	gone := make([]string, 0, len(keys))
	var failed []error
	for i, err := range errs {
		if err == nil {
			gone = append(gone, keys[i])
		} else {
			failed = append(failed, err)
		}
	}
	return gone, deleteFailed(failed)
}

type nopSeekCloser struct{ io.ReadSeeker }

func (nopSeekCloser) Close() error { return nil }
