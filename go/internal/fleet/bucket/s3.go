package bucket

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/aws/ratelimit"
	"github.com/aws/aws-sdk-go-v2/aws/retry"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/credentials/ec2rolecreds"
	"github.com/aws/aws-sdk-go-v2/credentials/endpointcreds"
	"github.com/aws/aws-sdk-go-v2/credentials/stscreds"
	"github.com/aws/aws-sdk-go-v2/feature/ec2/imds"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/aws-sdk-go-v2/service/sts"
	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"

	"github.com/Cell-Objects/mitosis-go/go/internal/policy/config"
)

type Environment func(name string) string

func ProcessEnvironment() Environment {
	return func(name string) string { return config.String(os.LookupEnv, name) }
}

func IsolatedEnvironment() Environment { return func(string) string { return "" } }

type StaticCredentials struct {
	AccessKeyID     string
	SecretAccessKey string
	SessionToken    string
}

type S3Options struct {
	Bucket      string
	Endpoint    string
	Region      string
	Credentials *StaticCredentials `optional:"the environment's or the machine's credentials"`
	App         string
	NoProxy     bool
	Dial        DialFunc `optional:"a plain connection: the node's own buckets go wherever the operator says"`
	Remote      bool
	Env         Environment `optional:"the process's environment"`
	Timeouts    Timeouts
}

type S3 struct {
	name     string
	timeouts Timeouts
	steps    bool
	lanes    [laneCount]*s3.Client
	closers  []func()

	bareIfMatch bool
}

func ResolveEnvEndpoint(env Environment) string {
	for _, name := range []string{"AWS_ENDPOINT_URL", "AWS_ENDPOINT"} {
		if value := env(name); value != "" {
			return value
		}
	}
	return ""
}

var unsupportedS3Variables = []string{
	"AWS_SERVER_SIDE_ENCRYPTION", "AWS_SSE_KMS_KEY_ID", "AWS_SSE_BUCKET_KEY_ENABLED", "AWS_SSE_CUSTOMER_KEY_BASE64",
	"AWS_SKIP_SIGNATURE", "AWS_REQUEST_PAYER", "AWS_UNSIGNED_PAYLOAD", "AWS_CHECKSUM_ALGORITHM",
}

func OpenS3(o S3Options) (*S3, error) {
	if o.Bucket == "" {
		return nil, configError("an s3:// bucket needs a name")
	}
	env := o.Env
	if env == nil {
		env = ProcessEnvironment()
	}
	if o.Dial != nil && !o.NoProxy {
		return nil, configError("an S3 bucket with a dialer of its caller's must ignore the proxy settings")
	}
	for _, name := range unsupportedS3Variables {
		if env(name) != "" {
			return nil, configError("%s is set, but this cellobjects build does not support it for an s3:// bucket; remove it", name)
		}
	}
	endpoint := o.Endpoint
	if endpoint == "" {
		endpoint = ResolveEnvEndpoint(env)
	}
	if endpoint != "" {
		if u, err := url.Parse(endpoint); err != nil || u.Scheme == "" || u.Host == "" {
			return nil, configError("the S3 endpoint must be an http:// or https:// URL, not %q", endpoint)
		}
	}
	region := o.Region
	if region == "" {
		region = "us-east-1"
	}
	timeouts := o.Timeouts.withDefaults()
	b := &S3{name: o.Bucket, timeouts: timeouts, steps: o.Remote}
	b.bareIfMatch = env("CELLOBJECTS_S3_UNQUOTED_IF_MATCH") == "1"
	provider := credentialsProvider(o.Credentials, env, region, timeouts, o.NoProxy)
	for l := laneBounded; l < laneCount; l++ {
		client := newClient(timeouts, l, clientOptions{
			noProxy: o.NoProxy, dial: o.Dial, remote: o.Remote,
		})
		b.closers = append(b.closers, client.CloseIdleConnections)
		var retryer aws.Retryer = aws.NopRetryer{}
		if l != laneCAS && l != laneUpload && timeouts.ReadRetries > 0 {
			retryer = readRetryer(timeouts)
		}
		b.lanes[l] = s3.New(s3.Options{
			Region:                     region,
			Credentials:                provider,
			HTTPClient:                 client,
			Retryer:                    retryer,
			AppID:                      o.App,
			UsePathStyle:               endpoint != "",
			BaseEndpoint:               nilIfEmpty(endpoint),
			RequestChecksumCalculation: aws.RequestChecksumCalculationWhenRequired,
			ResponseChecksumValidation: aws.ResponseChecksumValidationWhenRequired,
			DisableLogOutputChecksumValidationSkipped: true,
		})
	}
	return b, nil
}

func configError(format string, args ...any) error {
	return &Error{Kind: KindConfig, Op: "open", Err: fmt.Errorf(format, args...)}
}

func nilIfEmpty(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}

func readRetryer(t Timeouts) aws.Retryer {
	return retry.NewStandard(func(o *retry.StandardOptions) {
		o.MaxAttempts = 1 + t.ReadRetries
		o.RateLimiter = ratelimit.None
		o.Backoff = backoff{}
		o.Retryables = append([]retry.IsErrorRetryable{
			retry.IsErrorRetryableFunc(func(err error) aws.Ternary {
				var own *Error
				if errors.As(err, &own) {
					return aws.FalseTernary
				}
				var re *smithyhttp.ResponseError
				if errors.As(err, &re) && re.HTTPStatusCode() != 0 {
					code := re.HTTPStatusCode()
					return aws.BoolTernary(code >= 500 || code == 429 || code == 408)
				}
				var unsent *smithyhttp.RequestSendError
				return aws.BoolTernary(errors.As(err, &unsent))
			}),
		}, retry.DefaultRetryables...)
	})
}

type backoff struct{}

func (backoff) BackoffDelay(attempt int, _ error) (time.Duration, error) {
	return retryDelay(attempt), nil
}

func retryDelay(attempt int) time.Duration {
	d := 100 * time.Millisecond << min(max(attempt, 0), 8)
	if d > 15*time.Second {
		d = 15 * time.Second
	}
	return d/2 + rand.N(d/2+1)
}

func credentialsProvider(static *StaticCredentials, env Environment, region string, t Timeouts, noProxy bool) aws.CredentialsProvider {
	var provider aws.CredentialsProvider
	client := newHTTPClient(t, laneBounded, noProxy)
	direct := newHTTPClient(t, laneBounded, true)
	switch {
	case static != nil:
		provider = credentials.NewStaticCredentialsProvider(static.AccessKeyID, static.SecretAccessKey, static.SessionToken)
	case env("AWS_ACCESS_KEY_ID") != "" && env("AWS_SECRET_ACCESS_KEY") != "":
		token := env("AWS_SESSION_TOKEN")
		if token == "" {
			token = env("AWS_TOKEN")
		}
		provider = credentials.NewStaticCredentialsProvider(env("AWS_ACCESS_KEY_ID"), env("AWS_SECRET_ACCESS_KEY"), token)
	case env("AWS_WEB_IDENTITY_TOKEN_FILE") != "" && env("AWS_ROLE_ARN") != "":
		api := sts.New(sts.Options{
			Region:       region,
			BaseEndpoint: nilIfEmpty(env("AWS_ENDPOINT_URL_STS")),
			HTTPClient:   client,
		})
		provider = stscreds.NewWebIdentityRoleProvider(api, env("AWS_ROLE_ARN"),
			stscreds.IdentityTokenFile(env("AWS_WEB_IDENTITY_TOKEN_FILE")),
			func(o *stscreds.WebIdentityRoleOptions) {
				o.RoleSessionName = env("AWS_ROLE_SESSION_NAME")
				if o.RoleSessionName == "" {
					o.RoleSessionName = "WebIdentitySession"
				}
			})
	case env("AWS_CONTAINER_CREDENTIALS_RELATIVE_URI") != "" || env("AWS_CONTAINER_CREDENTIALS_FULL_URI") != "":
		uri := env("AWS_CONTAINER_CREDENTIALS_FULL_URI")
		if relative := env("AWS_CONTAINER_CREDENTIALS_RELATIVE_URI"); relative != "" {
			uri = "http://169.254.170.2" + relative
		}
		provider = endpointcreds.New(uri, func(o *endpointcreds.Options) {
			o.HTTPClient = direct
			if file := env("AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE"); file != "" {
				o.AuthorizationTokenProvider = endpointcreds.TokenProviderFunc(func() (string, error) {
					token, err := os.ReadFile(file)
					if err != nil {
						return "", err
					}
					return strings.TrimSpace(string(token)), nil
				})
			} else {
				o.AuthorizationToken = env("AWS_CONTAINER_AUTHORIZATION_TOKEN")
			}
		})
	default:
		provider = ec2rolecreds.New(func(o *ec2rolecreds.Options) {
			fallback := aws.FalseTernary
			if allowed, _ := strconv.ParseBool(env("AWS_IMDSV1_FALLBACK")); allowed {
				fallback = aws.TrueTernary
			}
			o.Client = imds.New(imds.Options{
				Endpoint:       env("AWS_METADATA_ENDPOINT"),
				HTTPClient:     direct,
				EnableFallback: fallback,
			})
		})
	}
	return aws.NewCredentialsCache(credentialErrors{provider}, func(o *aws.CredentialsCacheOptions) {
		o.ExpiryWindow = 5 * time.Minute
	})
}

type credentialErrors struct{ aws.CredentialsProvider }

func (p credentialErrors) Retrieve(ctx context.Context) (aws.Credentials, error) {
	value, err := p.CredentialsProvider.Retrieve(ctx)
	if err != nil {
		return value, &Error{Kind: KindNotSent, Op: "get credentials", Err: err}
	}
	return value, nil
}

func s3Error(op, key string, err error) *Error {
	var own *Error
	if errors.As(err, &own) {
		return &Error{Kind: own.Kind, Op: op, Key: key, Err: err}
	}
	e := &Error{Kind: KindOther, Op: op, Key: key, Err: err}
	var re *smithyhttp.ResponseError
	if errors.As(err, &re) {
		e.Status = re.HTTPStatusCode()
		e.Kind = kindForStatus(e.Status)
		if e.Status/100 == 3 {
			e.Err = sentOn(re.Response, err)
		}
	}
	var api smithy.APIError
	if errors.As(err, &api) {
		e.Code = api.ErrorCode()
	}
	if e.Kind == KindNotFound && e.Code == "NoSuchBucket" {
		e.Kind = KindNoBucket
	}
	return e
}

func sentOn(answer *smithyhttp.Response, err error) error {
	to, no := answer.Location()
	if no != nil {
		return err
	}
	bucket, _, _ := strings.Cut(strings.TrimPrefix(answer.Request.URL.Path, "/"), "/")
	endpoint := to.Scheme + "://" + strings.TrimPrefix(to.Host, bucket+".")
	return fmt.Errorf("%w; the store sends this on to %s: name that as the endpoint", err, endpoint)
}

func (b *S3) Backend() Backend { return BackendS3 }
func (b *S3) Name() string     { return b.name }

func (b *S3) Close() error {
	for _, closer := range b.closers {
		closer()
	}
	return nil
}

func (b *S3) bounded(ctx context.Context) (context.Context, context.CancelFunc) {
	if b.steps {
		return context.WithCancel(ctx)
	}
	return context.WithTimeout(ctx, b.timeouts.RetryCeiling)
}

func (b *S3) Head(ctx context.Context, key string) (Meta, error) {
	ctx, cancel := b.bounded(ctx)
	defer cancel()
	out, err := b.lanes[laneBounded].HeadObject(ctx, &s3.HeadObjectInput{Bucket: &b.name, Key: &key})
	if err != nil {
		return Meta{}, s3Error("head", key, err)
	}
	etag := aws.ToString(out.ETag)
	return Meta{
		Key:        key,
		Size:       uint64(max(aws.ToInt64(out.ContentLength), 0)),
		ETag:       etag,
		Token:      etag,
		Version:    aws.ToString(out.VersionId),
		ModifiedMs: timeMs(out.LastModified),
		Attributes: attributesFrom(out.ContentType, out.ContentLanguage, out.ContentDisposition,
			out.ContentEncoding, out.CacheControl, metadataEntries(out.Metadata)),
	}, nil
}

func timeMs(t *time.Time) int64 {
	if t == nil {
		return 0
	}
	return t.UnixMilli()
}

func metadataEntries(m map[string]string) []MetadataEntry {
	if len(m) == 0 {
		return nil
	}
	entries := make([]MetadataEntry, 0, len(m))
	for _, name := range sortedKeys(m) {
		entries = append(entries, MetadataEntry{Name: name, Value: m[name]})
	}
	return entries
}

func metadataMap(entries []MetadataEntry) map[string]string {
	if len(entries) == 0 {
		return nil
	}
	m := make(map[string]string, len(entries))
	for _, entry := range entries {
		m[entry.Name] = entry.Value
	}
	return m
}

func (b *S3) Get(ctx context.Context, key string, opts GetOptions) (*Object, error) {
	input := &s3.GetObjectInput{Bucket: &b.name, Key: &key}
	if header := opts.Range.header(); header != "" {
		if err := opts.Range.validate(); err != nil {
			return nil, &Error{Kind: KindNotSent, Op: "get", Key: key, Err: err}
		}
		input.Range = &header
	}
	ifMatch, err := matchHeader(key, opts)
	if err != nil {
		return nil, err
	}
	input.IfMatch = nilIfEmpty(ifMatch)
	input.IfNoneMatch = nilIfEmpty(opts.IfNoneMatch)

	l := laneBounded
	cancel := context.CancelFunc(func() {})
	if opts.Streaming {
		l = laneStream
		ctx, cancel = context.WithCancel(ctx)
	} else {
		ctx, cancel = b.bounded(ctx)
	}
	out, err := b.lanes[l].GetObject(ctx, input)
	if err != nil {
		cancel()
		return nil, s3Error("get", key, err)
	}
	length := uint64(max(aws.ToInt64(out.ContentLength), 0))
	etag := aws.ToString(out.ETag)
	object := &Object{
		Meta: Meta{
			Key:        key,
			Size:       length,
			ETag:       etag,
			Token:      etag,
			Version:    aws.ToString(out.VersionId),
			ModifiedMs: timeMs(out.LastModified),
			Attributes: attributesFrom(out.ContentType, out.ContentLanguage, out.ContentDisposition,
				out.ContentEncoding, out.CacheControl, metadataEntries(out.Metadata)),
		},
		Length: length,
		Body:   &cancelBody{ReadCloser: out.Body, cancel: cancel},
	}
	if opts.Range.Kind != RangeWhole {
		if err := object.applyContentRange(opts.Range, aws.ToString(out.ContentRange)); err != nil {
			_ = object.Body.Close()
			return nil, &Error{Kind: KindInvalidRange, Op: "get", Key: key, Err: err}
		}
	}
	return object, nil
}

func matchHeader(key string, opts GetOptions) (string, error) {
	if opts.IfToken == "" {
		return opts.IfMatch, nil
	}
	if opts.IfMatch != "" {
		return "", &Error{Kind: KindNotSupported, Op: "get", Key: key,
			Err: errors.New("a read takes an If-Match condition or a token pin, not both")}
	}
	return opts.IfToken, nil
}

func (o *Object) applyContentRange(asked Range, header string) error {
	if header == "" {
		return errors.New("received non-partial response when range requested")
	}
	start, end, size, err := parseContentRange(header)
	if err != nil {
		return err
	}
	wantStart, wantEnd, err := asked.resolve(size)
	if err != nil {
		return err
	}
	if start != wantStart || end != wantEnd {
		return fmt.Errorf("requested bytes %d..%d, got %d..%d", wantStart, wantEnd, start, end)
	}
	o.Meta.Size = size
	o.Offset = start
	o.Length = end - start
	return nil
}

func parseContentRange(header string) (start, end, size uint64, err error) {
	bad := func() (uint64, uint64, uint64, error) {
		return 0, 0, 0, fmt.Errorf("failed to parse value for CONTENT_RANGE header: %q", header)
	}
	rest, ok := strings.CutPrefix(strings.TrimSpace(header), "bytes ")
	if !ok {
		return bad()
	}
	span, total, ok := strings.Cut(rest, "/")
	if !ok {
		return bad()
	}
	first, last, ok := strings.Cut(span, "-")
	if !ok {
		return bad()
	}
	start, err1 := strconv.ParseUint(first, 10, 63)
	stop, err2 := strconv.ParseUint(last, 10, 63)
	size, err3 := strconv.ParseUint(total, 10, 63)
	if err1 != nil || err2 != nil || err3 != nil || stop < start {
		return bad()
	}
	return start, stop + 1, size, nil
}

func (b *S3) Put(ctx context.Context, key string, body []byte, opts PutOptions) (PutResult, error) {
	if err := notSent(ctx, "put", key); err != nil {
		return PutResult{}, err
	}
	if opts.Mode == Overwrite && opts.Streaming {
		var result PutResult
		err := retryIdempotent(ctx, b.timeouts, func() (err error) {
			result, err = b.put(ctx, laneUpload, key, body, opts)
			return err
		})
		return result, err
	}
	ctx, cancel := b.bounded(ctx)
	defer cancel()
	l := laneCAS
	if opts.Mode == Overwrite {
		l = laneBounded
	}
	return b.put(ctx, l, key, body, opts)
}

func (b *S3) put(ctx context.Context, l lane, key string, body []byte, opts PutOptions) (PutResult, error) {
	input := &s3.PutObjectInput{
		Bucket:             &b.name,
		Key:                &key,
		Body:               bytes.NewReader(body),
		ContentLength:      aws.Int64(int64(len(body))),
		ContentType:        opts.Attributes.pointer(HeaderContentType),
		ContentLanguage:    opts.Attributes.pointer(HeaderContentLanguage),
		ContentDisposition: opts.Attributes.pointer(HeaderContentDisposition),
		ContentEncoding:    opts.Attributes.pointer(HeaderContentEncoding),
		CacheControl:       opts.Attributes.pointer(HeaderCacheControl),
		Metadata:           metadataMap(opts.Attributes.Metadata),
	}
	switch opts.Mode {
	case Create:
		input.IfNoneMatch = aws.String("*")
	case Update:
		tag := opts.Token
		if b.bareIfMatch {
			tag = bareETag(tag)
		}
		if tag == "" {
			return PutResult{}, emptyToken(key)
		}
		input.IfMatch = aws.String(tag)
	case Overwrite:
	}
	out, err := b.lanes[l].PutObject(ctx, input)
	if err != nil {
		return PutResult{}, conditionalPutError(s3Error("put", key, err), opts.Mode)
	}
	etag := aws.ToString(out.ETag)
	if err := requireToken(BackendS3, "put", key, etag); err != nil {
		return PutResult{}, err
	}
	return PutResult{Token: etag, ETag: etag, Version: aws.ToString(out.VersionId)}, nil
}

func emptyToken(key string) error {
	return &Error{Kind: KindNotSent, Op: "put", Key: key,
		Err: errors.New("a conditional update needs a token, and an empty one would send no precondition")}
}

func conditionalPutError(e *Error, mode PutMode) error {
	switch mode {
	case Create:
		if e.Kind == KindPrecondition || e.Kind == KindNotModified {
			e.Kind = KindAlreadyExists
		}
	case Update:
		if e.Kind == KindNotFound {
			e.Kind = KindPrecondition
		}
	case Overwrite:
	}
	return e
}

func (b *S3) Delete(ctx context.Context, key string) error {
	ctx, cancel := b.bounded(ctx)
	defer cancel()
	_, err := b.lanes[laneBounded].DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: &b.name, Key: &key})
	if err != nil {
		e := s3Error("delete", key, err)
		if e.Kind == KindNotFound {
			return nil
		}
		return e
	}
	return nil
}

const s3DeleteBatch = 1000

func (b *S3) DeleteMany(ctx context.Context, keys []string) ([]string, error) {
	gone := make([]string, 0, len(keys))
	var failed []error
	for len(keys) > 0 {
		batch := keys[:min(len(keys), s3DeleteBatch)]
		keys = keys[len(batch):]
		deleted, err := b.deleteBatch(ctx, batch)
		if err != nil && IsUnsupportedOperation(err) {
			deleted, err = deleteEach(ctx, batch, b.Delete)
		}
		gone = append(gone, deleted...)
		if err != nil {
			failed = append(failed, err)
		}
	}
	return gone, deleteFailed(failed)
}

func (b *S3) deleteBatch(ctx context.Context, keys []string) ([]string, error) {
	ctx, cancel := b.bounded(ctx)
	defer cancel()
	objects := make([]types.ObjectIdentifier, len(keys))
	for i := range keys {
		objects[i] = types.ObjectIdentifier{Key: &keys[i]}
	}
	out, err := b.lanes[laneBounded].DeleteObjects(ctx, &s3.DeleteObjectsInput{
		Bucket: &b.name,
		Delete: &types.Delete{Objects: objects, Quiet: aws.Bool(false)},
	})
	if err != nil {
		return nil, s3Error("delete", keys[0], err)
	}
	gone := make([]string, 0, len(keys))
	for _, deleted := range out.Deleted {
		gone = append(gone, aws.ToString(deleted.Key))
	}
	var left []error
	for _, failed := range out.Errors {
		key, code := aws.ToString(failed.Key), aws.ToString(failed.Code)
		if code == "NoSuchKey" {
			gone = append(gone, key)
			continue
		}
		left = append(left, &Error{Kind: KindOther, Code: code, Op: "delete", Key: key,
			Err: errors.New(aws.ToString(failed.Message))})
	}
	return gone, deleteFailed(left)
}

func (b *S3) List(ctx context.Context, opts ListOptions) (ListPage, error) {
	ctx, cancel := b.bounded(ctx)
	defer cancel()
	input := &s3.ListObjectsV2Input{
		Bucket:            &b.name,
		Prefix:            nilIfEmpty(opts.Prefix),
		Delimiter:         nilIfEmpty(opts.Delimiter),
		StartAfter:        nilIfEmpty(opts.StartAfter),
		ContinuationToken: nilIfEmpty(opts.Token),
	}
	if opts.Limit > 0 {
		input.MaxKeys = aws.Int32(int32(min(opts.Limit, 1000)))
	}
	out, err := b.lanes[laneBounded].ListObjectsV2(ctx, input)
	if err != nil {
		return ListPage{}, s3Error("list", opts.Prefix, err)
	}
	var page ListPage
	for i := range out.Contents {
		object := &out.Contents[i]
		etag := aws.ToString(object.ETag)
		page.Objects = append(page.Objects, Meta{
			Key:        aws.ToString(object.Key),
			Size:       uint64(max(aws.ToInt64(object.Size), 0)),
			ETag:       etag,
			Token:      etag,
			ModifiedMs: timeMs(object.LastModified),
		})
	}
	for _, common := range out.CommonPrefixes {
		page.Prefixes = append(page.Prefixes, aws.ToString(common.Prefix))
	}
	if aws.ToBool(out.IsTruncated) {
		page.NextToken = aws.ToString(out.NextContinuationToken)
		if page.NextToken == "" {
			return ListPage{}, &Error{Kind: KindOther, Op: "list", Key: opts.Prefix,
				Err: errors.New("the store truncated the listing and gave no continuation token")}
		}
	}
	return page, nil
}

func (b *S3) Copy(ctx context.Context, from, to string, opts CopyOptions) error {
	if opts.IfNotExists {
		return &Error{Kind: KindNotSupported, Op: "copy", Key: to,
			Err: errors.New("an s3:// bucket has no conditional copy; write the object with a create instead")}
	}
	ctx, cancel := b.bounded(ctx)
	defer cancel()
	_, err := b.lanes[laneBounded].CopyObject(ctx, &s3.CopyObjectInput{
		Bucket:     &b.name,
		Key:        &to,
		CopySource: aws.String((&url.URL{Path: b.name + "/" + from}).EscapedPath()),
	})
	if err != nil {
		return s3Error("copy", to, err)
	}
	return nil
}

func (b *S3) BeginMultipart(ctx context.Context, key string, attributes Attributes) (Multipart, error) {
	ctx, cancel := b.bounded(ctx)
	defer cancel()
	out, err := b.lanes[laneBounded].CreateMultipartUpload(ctx, &s3.CreateMultipartUploadInput{
		Bucket:             &b.name,
		Key:                &key,
		ContentType:        attributes.pointer(HeaderContentType),
		ContentLanguage:    attributes.pointer(HeaderContentLanguage),
		ContentDisposition: attributes.pointer(HeaderContentDisposition),
		ContentEncoding:    attributes.pointer(HeaderContentEncoding),
		CacheControl:       attributes.pointer(HeaderCacheControl),
		Metadata:           metadataMap(attributes.Metadata),
	})
	if err != nil {
		return nil, s3Error("multipart", key, err)
	}
	return &s3Multipart{bucket: b, key: key, id: aws.ToString(out.UploadId)}, nil
}

type s3Multipart struct {
	bucket *S3
	key    string
	id     string
	parts  []types.CompletedPart
}

func (u *s3Multipart) PutPart(ctx context.Context, data []byte) error {
	return retryIdempotent(ctx, u.bucket.timeouts, func() error { return u.putPart(ctx, data) })
}

func (u *s3Multipart) putPart(ctx context.Context, data []byte) error {
	number := int32(len(u.parts) + 1)
	out, err := u.bucket.lanes[laneUpload].UploadPart(ctx, &s3.UploadPartInput{
		Bucket:        &u.bucket.name,
		Key:           &u.key,
		UploadId:      &u.id,
		PartNumber:    &number,
		Body:          bytes.NewReader(data),
		ContentLength: aws.Int64(int64(len(data))),
	})
	if err != nil {
		return s3Error("part", u.key, err)
	}
	u.parts = append(u.parts, types.CompletedPart{ETag: out.ETag, PartNumber: &number})
	return nil
}

func (u *s3Multipart) Complete(ctx context.Context) (PutResult, error) {
	ctx, cancel := u.bucket.bounded(ctx)
	defer cancel()
	out, err := u.bucket.lanes[laneBounded].CompleteMultipartUpload(ctx, &s3.CompleteMultipartUploadInput{
		Bucket:          &u.bucket.name,
		Key:             &u.key,
		UploadId:        &u.id,
		MultipartUpload: &types.CompletedMultipartUpload{Parts: u.parts},
	})
	if err != nil {
		return PutResult{}, s3Error("complete", u.key, err)
	}
	etag := aws.ToString(out.ETag)
	if err := requireToken(BackendS3, "complete", u.key, etag); err != nil {
		return PutResult{}, err
	}
	return PutResult{Token: etag, ETag: etag, Version: aws.ToString(out.VersionId)}, nil
}

func (u *s3Multipart) Abort(ctx context.Context) error {
	ctx, cancel := u.bucket.bounded(ctx)
	defer cancel()
	_, err := u.bucket.lanes[laneBounded].AbortMultipartUpload(ctx, &s3.AbortMultipartUploadInput{
		Bucket: &u.bucket.name, Key: &u.key, UploadId: &u.id,
	})
	if err != nil {
		e := s3Error("abort", u.key, err)
		if e.Code == "NoSuchUpload" {
			return nil
		}
		return e
	}
	return nil
}
