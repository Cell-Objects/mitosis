package bucket

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"net/http"
	"strings"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/policy"
	"github.com/Azure/azure-sdk-for-go/sdk/azidentity"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/blob"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/blockblob"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/container"
)

const (
	azuriteAccount  = "devstoreaccount1"
	azuriteKey      = "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw=="
	azuriteEndpoint = "http://127.0.0.1:10000/" + azuriteAccount
)

type AzureOptions struct {
	Container string
	App       string
	Timeouts  Timeouts
	Env       AzureEnv

	endpoint string
}

type Azure struct {
	name     string
	timeouts Timeouts
	lanes    [laneCount]*container.Client
	closers  []func()
}

func OpenAzure(o AzureOptions) (*Azure, error) {
	if o.Container == "" {
		return nil, configError("an az:// bucket needs a container name")
	}
	timeouts := o.Timeouts.withDefaults()
	var config azureConfig
	if o.endpoint == "" {
		env := o.Env
		if env == nil {
			env = AzureEnvFromProcess()
		}
		var err error
		if config, err = azureConfigFor(env); err != nil {
			return nil, err
		}
	}
	b := &Azure{name: o.Container, timeouts: timeouts}
	credentialClient := newHTTPClient(timeouts, laneBounded, false)
	access, err := azureAccessFor(o, config, credentialClient)
	if err != nil {
		return nil, configError("build azure client: %w", err)
	}
	for l := laneBounded; l < laneCount; l++ {
		client := newHTTPClient(timeouts, l, false)
		b.closers = append(b.closers, client.CloseIdleConnections)
		retries := policy.RetryOptions{MaxRetries: -1}
		if l != laneCAS && l != laneUpload && timeouts.ReadRetries > 0 {
			retries = policy.RetryOptions{
				MaxRetries:    int32(timeouts.ReadRetries),
				RetryDelay:    retryDelay(0),
				MaxRetryDelay: timeouts.Request,
			}
		}
		options := &container.ClientOptions{ClientOptions: azcore.ClientOptions{
			Retry:     retries,
			Transport: client,
			Telemetry: policy.TelemetryOptions{ApplicationID: azureApp(o.App)},
		}}
		sdk, err := azureContainer(access, options)
		if err != nil {
			return nil, configError("build azure client: %w", err)
		}
		b.lanes[l] = sdk
	}
	return b, nil
}

func azureApp(app string) string {
	if app == "" {
		return "cellobjects"
	}
	label := "app/" + app
	if len(label) > 24 {
		label = label[:24]
	}
	return label
}

type azureCredential struct{ azcore.TokenCredential }

func (c azureCredential) GetToken(ctx context.Context, options policy.TokenRequestOptions) (azcore.AccessToken, error) {
	token, err := c.TokenCredential.GetToken(ctx, options)
	if err != nil {
		return token, &Error{Kind: KindNotSent, Op: "get credentials", Err: err}
	}
	return token, nil
}

type azureAccess interface{ isAzureAccess() }

type azureUnsigned struct{ url string }

type azureSharedKey struct {
	url string
	key *container.SharedKeyCredential
}

type azureIdentity struct {
	url   string
	token azcore.TokenCredential
}

func (azureUnsigned) isAzureAccess()  {}
func (azureSharedKey) isAzureAccess() {}
func (azureIdentity) isAzureAccess()  {}

func azureAccessFor(o AzureOptions, config azureConfig, client *http.Client) (azureAccess, error) {
	switch {
	case o.endpoint != "":
		return azureUnsigned{strings.TrimSuffix(o.endpoint, "/") + "/" + o.Container}, nil
	case config.useEmulator:
		key, err := container.NewSharedKeyCredential(azuriteAccount, azuriteKey)
		if err != nil {
			return nil, err
		}
		return azureSharedKey{azuriteEndpoint + "/" + o.Container, key}, nil
	case config.account == "":
		return nil, errors.New("an az:// bucket needs a storage account")
	}
	url := "https://" + config.account + ".blob.core.windows.net/" + o.Container
	if config.accessKey != "" {
		key, err := container.NewSharedKeyCredential(config.account, config.accessKey)
		if err != nil {
			return nil, err
		}
		return azureSharedKey{url, key}, nil
	}
	token, err := azureTokenCredential(config, client)
	if err != nil {
		return nil, err
	}
	return azureIdentity{url, token}, nil
}

func azureTokenCredential(config azureConfig, client *http.Client) (azcore.TokenCredential, error) {
	options := azcore.ClientOptions{Transport: client}
	switch {
	case config.workload:
		return azidentity.NewWorkloadIdentityCredential(&azidentity.WorkloadIdentityCredentialOptions{
			ClientOptions: options,
			ClientID:      config.clientID,
			TenantID:      config.tenantID,
			TokenFilePath: config.tokenFile,
		})
	default:
		managed := &azidentity.ManagedIdentityCredentialOptions{ClientOptions: options}
		switch {
		case config.clientID != "":
			managed.ID = azidentity.ClientID(config.clientID)
		case config.objectID != "":
			managed.ID = azidentity.ObjectID(config.objectID)
		case config.msiResource != "":
			managed.ID = azidentity.ResourceID(config.msiResource)
		}
		return azidentity.NewManagedIdentityCredential(managed)
	}
}

func azureContainer(access azureAccess, options *container.ClientOptions) (*container.Client, error) {
	switch a := access.(type) {
	case azureUnsigned:
		return container.NewClientWithNoCredential(a.url, options)
	case azureSharedKey:
		return container.NewClientWithSharedKeyCredential(a.url, a.key, options)
	case azureIdentity:
		return container.NewClient(a.url, azureCredential{a.token}, options)
	}
	return nil, errors.New("no azure access was chosen")
}

func azureError(op, key string, err error) *Error {
	e := &Error{Kind: KindOther, Op: op, Key: key, Err: err}
	var own *Error
	if errors.As(err, &own) {
		e.Kind = own.Kind
		return e
	}
	var re *azcore.ResponseError
	if errors.As(err, &re) {
		e.Status = re.StatusCode
		e.Code = re.ErrorCode
		e.Kind = kindForStatus(re.StatusCode)
		if e.Kind == KindNotFound && e.Code == "ContainerNotFound" {
			e.Kind = KindNoBucket
		}
	}
	return e
}

func (b *Azure) Backend() Backend { return BackendAzure }
func (b *Azure) Name() string     { return b.name }

func (b *Azure) Close() error {
	for _, closer := range b.closers {
		closer()
	}
	return nil
}

func (b *Azure) bounded(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, b.timeouts.RetryCeiling)
}

func etagString(etag *azcore.ETag) string {
	if etag == nil {
		return ""
	}
	return string(*etag)
}

func azureMetadata(m map[string]*string) []MetadataEntry {
	plain := make(map[string]string, len(m))
	for name, value := range m {
		if value != nil {
			plain[strings.ToLower(name)] = *value
		}
	}
	return metadataEntries(plain)
}

func deref(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}

func (b *Azure) Head(ctx context.Context, key string) (Meta, error) {
	ctx, cancel := b.bounded(ctx)
	defer cancel()
	var raw *http.Response
	ctx = policy.WithCaptureResponse(ctx, &raw)
	out, err := b.lanes[laneBounded].NewBlobClient(key).GetProperties(ctx, nil)
	if err != nil {
		return Meta{}, azureError("head", key, err)
	}
	etag := etagString(out.ETag)
	meta := Meta{
		Key:        key,
		ETag:       etag,
		Token:      etag,
		Version:    deref(out.VersionID),
		ModifiedMs: timeMs(out.LastModified),
		Attributes: azureAttributes(raw, azureMetadata(out.Metadata)),
	}
	if out.ContentLength != nil {
		meta.Size = uint64(max(*out.ContentLength, 0))
	}
	return meta, nil
}

func (b *Azure) Get(ctx context.Context, key string, opts GetOptions) (*Object, error) {
	if err := opts.Range.validate(); err != nil {
		return nil, &Error{Kind: KindNotSent, Op: "get", Key: key, Err: err}
	}
	match, err := matchHeader(key, opts)
	if err != nil {
		return nil, err
	}
	asked := opts.Range
	if asked.Kind == RangeSuffix {
		meta, err := b.Head(ctx, key)
		if err != nil {
			return nil, err
		}
		if match == "" {
			match = meta.ETag
		}
		if meta.Size == 0 {
			asked = Whole()
		} else {
			start, _, err := asked.resolve(meta.Size)
			if err != nil {
				return nil, &Error{Kind: KindNotSent, Op: "get", Key: key, Err: err}
			}
			asked = From(start)
		}
	}
	conditions := &blob.ModifiedAccessConditions{}
	if match != "" {
		tag := azcore.ETag(match)
		conditions.IfMatch = &tag
	}
	if opts.IfNoneMatch != "" {
		tag := azcore.ETag(opts.IfNoneMatch)
		conditions.IfNoneMatch = &tag
	}
	options := &blob.DownloadStreamOptions{
		AccessConditions: &blob.AccessConditions{ModifiedAccessConditions: conditions},
	}
	ranged := false
	switch asked.Kind {
	case RangeFrom:
		options.Range = blob.HTTPRange{Offset: int64(asked.Offset)}
		ranged = asked.Offset > 0
	case RangeBounded:
		options.Range = blob.HTTPRange{Offset: int64(asked.Offset), Count: int64(asked.Length)}
		ranged = true
	case RangeWhole:
	case RangeSuffix:
	}

	l := laneBounded
	cancel := context.CancelFunc(func() {})
	if opts.Streaming {
		l = laneStream
		ctx, cancel = context.WithCancel(ctx)
	} else {
		ctx, cancel = b.bounded(ctx)
	}
	var raw *http.Response
	ctx = policy.WithCaptureResponse(ctx, &raw)
	out, err := b.lanes[l].NewBlobClient(key).DownloadStream(ctx, options)
	if err != nil {
		cancel()
		return nil, azureError("get", key, err)
	}
	if out.Body == nil {
		cancel()
		return nil, &Error{Kind: KindNotModified, Status: http.StatusNotModified, Code: deref(out.ErrorCode),
			Op: "get", Key: key, Err: errors.New("the condition was not met")}
	}
	etag := etagString(out.ETag)
	object := &Object{
		Meta: Meta{
			Key:        key,
			ETag:       etag,
			Token:      etag,
			Version:    deref(out.VersionID),
			ModifiedMs: timeMs(out.LastModified),
			Attributes: azureAttributes(raw, azureMetadata(out.Metadata)),
		},
		Body: &cancelBody{ReadCloser: out.Body, cancel: cancel},
	}
	if out.ContentLength != nil {
		object.Length = uint64(max(*out.ContentLength, 0))
	}
	object.Meta.Size = object.Length
	if ranged {
		if err := object.applyContentRange(asked, deref(out.ContentRange)); err != nil {
			_ = object.Body.Close()
			return nil, &Error{Kind: KindInvalidRange, Op: "get", Key: key, Err: err}
		}
	}
	return object, nil
}

func azureAttributes(raw *http.Response, metadata []MetadataEntry) Attributes {
	header := func(name string) *string {
		if raw == nil || len(raw.Header.Values(name)) == 0 {
			return nil
		}
		value := raw.Header.Get(name)
		return &value
	}
	return attributesFrom(header("Content-Type"), header("Content-Language"), header("Content-Disposition"),
		header("Content-Encoding"), header("Cache-Control"), metadata)
}

func azureHeaders(a Attributes) (*blob.HTTPHeaders, map[string]*string) {
	headers := &blob.HTTPHeaders{
		BlobContentType:        a.pointer(HeaderContentType),
		BlobContentLanguage:    a.pointer(HeaderContentLanguage),
		BlobContentDisposition: a.pointer(HeaderContentDisposition),
		BlobContentEncoding:    a.pointer(HeaderContentEncoding),
		BlobCacheControl:       a.pointer(HeaderCacheControl),
	}
	var metadata map[string]*string
	if len(a.Metadata) > 0 {
		metadata = make(map[string]*string, len(a.Metadata))
		for _, entry := range a.Metadata {
			metadata[entry.Name] = &entry.Value
		}
	}
	return headers, metadata
}

func (b *Azure) Put(ctx context.Context, key string, body []byte, opts PutOptions) (PutResult, error) {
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

func (b *Azure) put(ctx context.Context, l lane, key string, body []byte, opts PutOptions) (PutResult, error) {
	headers, metadata := azureHeaders(opts.Attributes)
	options := &blockblob.UploadOptions{HTTPHeaders: headers, Metadata: metadata}
	switch opts.Mode {
	case Create:
		any := azcore.ETagAny
		options.AccessConditions = &blob.AccessConditions{
			ModifiedAccessConditions: &blob.ModifiedAccessConditions{IfNoneMatch: &any},
		}
	case Update:
		if opts.Token == "" {
			return PutResult{}, emptyToken(key)
		}
		tag := azcore.ETag(opts.Token)
		options.AccessConditions = &blob.AccessConditions{
			ModifiedAccessConditions: &blob.ModifiedAccessConditions{IfMatch: &tag},
		}
	case Overwrite:
	}
	out, err := b.lanes[l].NewBlockBlobClient(key).Upload(ctx, nopSeekCloser{bytes.NewReader(body)}, options)
	if err != nil {
		e := azureError("put", key, err)
		if opts.Mode == Create && (e.Kind == KindPrecondition || e.Kind == KindNotModified) {
			e.Kind = KindAlreadyExists
		}
		return PutResult{}, e
	}
	etag := etagString(out.ETag)
	if err := requireToken(BackendAzure, "put", key, etag); err != nil {
		return PutResult{}, err
	}
	return PutResult{Token: etag, ETag: etag, Version: deref(out.VersionID)}, nil
}

func (b *Azure) Delete(ctx context.Context, key string) error {
	ctx, cancel := b.bounded(ctx)
	defer cancel()
	_, err := b.lanes[laneBounded].NewBlobClient(key).Delete(ctx, nil)
	if err != nil {
		e := azureError("delete", key, err)
		if e.Kind == KindNotFound {
			return nil
		}
		return e
	}
	return nil
}

func (b *Azure) DeleteMany(ctx context.Context, keys []string) ([]string, error) {
	return deleteConcurrently(ctx, keys, b.Delete)
}

func (b *Azure) List(ctx context.Context, opts ListOptions) (ListPage, error) {
	if opts.StartAfter != "" {
		return ListPage{}, &Error{Kind: KindNotSupported, Op: "list", Key: opts.Prefix,
			Err: errors.New("az:// cannot resume a listing by name, because Azure listing has no start-after")}
	}
	ctx, cancel := b.bounded(ctx)
	defer cancel()
	var limit *int32
	if opts.Limit > 0 {
		n := int32(min(opts.Limit, 5000))
		limit = &n
	}
	var page ListPage
	add := func(items []*container.BlobItem) {
		for _, item := range items {
			if item.Name == nil || item.Properties == nil {
				continue
			}
			meta := Meta{
				Key:        *item.Name,
				ModifiedMs: timeMs(item.Properties.LastModified),
				Version:    deref(item.VersionID),
			}
			if item.Properties.ContentLength != nil {
				meta.Size = uint64(max(*item.Properties.ContentLength, 0))
			}
			if etag := etagString(item.Properties.ETag); etag != "" {
				if !strings.HasPrefix(etag, `"`) && !strings.HasPrefix(etag, "W/") {
					etag = `"` + etag + `"`
				}
				meta.ETag, meta.Token = etag, etag
			}
			page.Objects = append(page.Objects, meta)
		}
	}
	client := b.lanes[laneBounded]
	if opts.Delimiter == "" {
		pager := client.NewListBlobsFlatPager(&container.ListBlobsFlatOptions{
			Prefix: nilIfEmpty(opts.Prefix), Marker: nilIfEmpty(opts.Token), MaxResults: limit,
		})
		out, err := pager.NextPage(ctx)
		if err != nil {
			return ListPage{}, azureError("list", opts.Prefix, err)
		}
		if out.Segment != nil {
			add(out.Segment.BlobItems)
		}
		page.NextToken = deref(out.NextMarker)
		return page, nil
	}
	pager := client.NewListBlobsHierarchyPager(opts.Delimiter, &container.ListBlobsHierarchyOptions{
		Prefix: nilIfEmpty(opts.Prefix), Marker: nilIfEmpty(opts.Token), MaxResults: limit,
	})
	out, err := pager.NextPage(ctx)
	if err != nil {
		return ListPage{}, azureError("list", opts.Prefix, err)
	}
	if out.Segment != nil {
		add(out.Segment.BlobItems)
		for _, prefix := range out.Segment.BlobPrefixes {
			page.Prefixes = append(page.Prefixes, deref(prefix.Name))
		}
	}
	page.NextToken = deref(out.NextMarker)
	return page, nil
}

func (b *Azure) Copy(ctx context.Context, from, to string, opts CopyOptions) error {
	ctx, cancel := b.bounded(ctx)
	defer cancel()
	l := laneBounded
	options := &blob.StartCopyFromURLOptions{}
	if opts.IfNotExists {
		l = laneCAS
		any := azcore.ETagAny
		options.AccessConditions = &blob.AccessConditions{
			ModifiedAccessConditions: &blob.ModifiedAccessConditions{IfNoneMatch: &any},
		}
	}
	source := b.lanes[laneBounded].NewBlobClient(from).URL()
	target := b.lanes[l].NewBlobClient(to)
	out, err := target.StartCopyFromURL(ctx, source, options)
	if err != nil {
		e := azureError("copy", to, err)
		if opts.IfNotExists && (e.Kind == KindPrecondition || e.Kind == KindNotModified) {
			e.Kind = KindAlreadyExists
		}
		return e
	}
	status := out.CopyStatus
	for attempt := 0; status != nil && *status == blob.CopyStatusTypePending; attempt++ {
		if err := sleepContext(ctx, retryDelay(attempt)); err != nil {
			return &Error{Kind: KindOther, Op: "copy", Key: to, Err: err}
		}
		props, err := target.GetProperties(ctx, nil)
		if err != nil {
			return azureError("copy", to, err)
		}
		status = props.CopyStatus
	}
	if status != nil && *status != blob.CopyStatusTypeSuccess {
		return &Error{Kind: KindOther, Op: "copy", Key: to, Err: fmt.Errorf("the copy ended %s", *status)}
	}
	return nil
}

func (b *Azure) BeginMultipart(_ context.Context, key string, attributes Attributes) (Multipart, error) {
	return &azureMultipart{bucket: b, key: key, attributes: attributes}, nil
}

type azureMultipart struct {
	bucket     *Azure
	key        string
	attributes Attributes
	blocks     []string
}

func (u *azureMultipart) PutPart(ctx context.Context, data []byte) error {
	return retryIdempotent(ctx, u.bucket.timeouts, func() error { return u.putPart(ctx, data) })
}

func (u *azureMultipart) putPart(ctx context.Context, data []byte) error {
	id := base64.StdEncoding.EncodeToString(fmt.Appendf(nil, "%020d", len(u.blocks)))
	client := u.bucket.lanes[laneUpload].NewBlockBlobClient(u.key)
	if _, err := client.StageBlock(ctx, id, nopSeekCloser{bytes.NewReader(data)}, nil); err != nil {
		return azureError("part", u.key, err)
	}
	u.blocks = append(u.blocks, id)
	return nil
}

func (u *azureMultipart) Complete(ctx context.Context) (PutResult, error) {
	ctx, cancel := u.bucket.bounded(ctx)
	defer cancel()
	headers, metadata := azureHeaders(u.attributes)
	client := u.bucket.lanes[laneBounded].NewBlockBlobClient(u.key)
	out, err := client.CommitBlockList(ctx, u.blocks, &blockblob.CommitBlockListOptions{
		HTTPHeaders: headers, Metadata: metadata,
	})
	if err != nil {
		return PutResult{}, azureError("complete", u.key, err)
	}
	etag := etagString(out.ETag)
	if err := requireToken(BackendAzure, "complete", u.key, etag); err != nil {
		return PutResult{}, err
	}
	return PutResult{Token: etag, ETag: etag, Version: deref(out.VersionID)}, nil
}

func (u *azureMultipart) Abort(context.Context) error {
	u.blocks = nil
	return nil
}
