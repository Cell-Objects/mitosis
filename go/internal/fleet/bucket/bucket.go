package bucket

import (
	"context"
	"fmt"
	"io"
	"strings"
	"time"

	policyline "github.com/Cell-Objects/mitosis-go/go/internal/policy/line"
)

type Backend int

const (
	BackendS3 Backend = iota
	BackendGCS
	BackendAzure
	BackendLocal
	BackendMemory
)

func (b Backend) Scheme() string {
	switch b {
	case BackendS3:
		return "s3"
	case BackendGCS:
		return "gs"
	case BackendAzure:
		return "az"
	case BackendLocal:
		return "dev"
	case BackendMemory:
		return "mem"
	}
	return "unknown"
}

func (b Backend) Precondition() string {
	if b == BackendGCS {
		return "x-goog-if-generation-match"
	}
	return "If-Match / If-None-Match"
}

func (b Backend) MetadataName(name string) string {
	if b == BackendAzure {
		return strings.ReplaceAll(name, "-", "_")
	}
	return name
}

func (b Backend) tokenHeader() string {
	if b == BackendGCS {
		return "x-goog-generation"
	}
	return "ETag"
}

type PutMode int

const (
	Overwrite PutMode = iota
	Create
	Update
)

type PutOptions struct {
	Mode       PutMode
	Token      string
	Attributes Attributes
	Streaming  bool
}

type PutResult struct {
	Token   string
	ETag    string
	Version string
}

type RangeKind int

const (
	RangeWhole RangeKind = iota
	RangeFrom
	RangeBounded
	RangeSuffix
)

type Range struct {
	Kind   RangeKind
	Offset uint64
	Length uint64
}

func Whole() Range             { return Range{} }
func From(offset uint64) Range { return Range{Kind: RangeFrom, Offset: offset} }
func Bounded(offset, length uint64) Range {
	return Range{Kind: RangeBounded, Offset: offset, Length: length}
}
func Suffix(length uint64) Range { return Range{Kind: RangeSuffix, Length: length} }

func (r Range) header() string {
	switch r.Kind {
	case RangeFrom:
		return fmt.Sprintf("bytes=%d-", r.Offset)
	case RangeBounded:
		return fmt.Sprintf("bytes=%d-%d", r.Offset, satAdd(r.Offset, r.Length)-1)
	case RangeSuffix:
		return fmt.Sprintf("bytes=-%d", r.Length)
	case RangeWhole:
		return ""
	}
	return ""
}

func (r Range) validate() error {
	if r.Kind == RangeBounded && r.Length == 0 {
		return fmt.Errorf("range of zero length starting at %d", r.Offset)
	}
	return nil
}

func (r Range) resolve(size uint64) (start, end uint64, err error) {
	if err := r.validate(); err != nil {
		return 0, 0, err
	}
	switch r.Kind {
	case RangeWhole:
		return 0, size, nil
	case RangeFrom:
		if r.Offset >= size {
			return 0, 0, fmt.Errorf("wanted range starting at %d, but object was only %d bytes long", r.Offset, size)
		}
		return r.Offset, size, nil
	case RangeBounded:
		if r.Offset >= size {
			return 0, 0, fmt.Errorf("wanted range starting at %d, but object was only %d bytes long", r.Offset, size)
		}
		end := satAdd(r.Offset, r.Length)
		if end > size {
			end = size
		}
		return r.Offset, end, nil
	case RangeSuffix:
		if r.Length >= size {
			return 0, size, nil
		}
		return size - r.Length, size, nil
	}
	return 0, 0, fmt.Errorf("unknown range kind %d", r.Kind)
}

func satAdd(a, b uint64) uint64 {
	if a+b < a {
		return ^uint64(0)
	}
	return a + b
}

type GetOptions struct {
	Range          Range
	IfMatch        string
	IfNoneMatch    string
	IfToken        string
	Streaming      bool
	WantAttributes bool
}

type Attributes struct {
	ContentType        string
	ContentLanguage    string
	ContentDisposition string
	ContentEncoding    string
	CacheControl       string
	Empty              Headers
	Metadata           []MetadataEntry
}

type Headers uint8

const (
	HeaderContentType Headers = 1 << iota
	HeaderContentLanguage
	HeaderContentDisposition
	HeaderContentEncoding
	HeaderCacheControl
)

func (a *Attributes) field(header Headers) *string {
	switch header {
	case HeaderContentType:
		return &a.ContentType
	case HeaderContentLanguage:
		return &a.ContentLanguage
	case HeaderContentDisposition:
		return &a.ContentDisposition
	case HeaderContentEncoding:
		return &a.ContentEncoding
	case HeaderCacheControl:
		return &a.CacheControl
	}
	panic("bucket: not one content header")
}

func (a *Attributes) Header(header Headers) (value string, present bool) {
	value = *a.field(header)
	return value, value != "" || a.Empty&header != 0
}

func (a *Attributes) SetHeader(header Headers, value string) {
	*a.field(header) = value
	a.Empty &^= header
	if value == "" {
		a.Empty |= header
	}
}

func (a *Attributes) pointer(header Headers) *string {
	if value, present := a.Header(header); present {
		return &value
	}
	return nil
}

func attributesFrom(contentType, language, disposition, encoding, cacheControl *string, metadata []MetadataEntry) Attributes {
	a := Attributes{Metadata: metadata}
	for i, value := range []*string{contentType, language, disposition, encoding, cacheControl} {
		if value != nil {
			a.SetHeader(1<<i, *value)
		}
	}
	return a
}

type MetadataEntry struct {
	Name  string
	Value string
}

func (a *Attributes) MetadataValue(name string) (string, bool) {
	for _, entry := range a.Metadata {
		if len(entry.Name) != len(name) {
			continue
		}
		match := true
		for i := 0; i < len(name); i++ {
			stored, wanted := entry.Name[i], name[i]
			if asciiLower(stored) != asciiLower(wanted) && !(stored == '_' && wanted == '-') {
				match = false
				break
			}
		}
		if match {
			return entry.Value, true
		}
	}
	return "", false
}

func asciiLower(c byte) byte {
	if c >= 'A' && c <= 'Z' {
		return c + 'a' - 'A'
	}
	return c
}

func (a Attributes) spelledFor(backend Backend) Attributes {
	if backend != BackendAzure || len(a.Metadata) == 0 {
		return a
	}
	out := a
	out.Metadata = make([]MetadataEntry, len(a.Metadata))
	for i, entry := range a.Metadata {
		out.Metadata[i] = MetadataEntry{Name: backend.MetadataName(entry.Name), Value: entry.Value}
	}
	return out
}

type Meta struct {
	Key        string
	Size       uint64
	ETag       string
	Version    string
	Token      string
	ModifiedMs int64
	Attributes Attributes
}

type Object struct {
	Meta   Meta
	Offset uint64
	Length uint64
	Body   io.ReadCloser
}

type ListOptions struct {
	Prefix     string
	Delimiter  string
	StartAfter string
	Limit      int
	Token      string
}

type ListPage struct {
	Objects   []Meta
	Prefixes  []string
	NextToken string
}

type CopyOptions struct {
	IfNotExists bool
}

type Multipart interface {
	PutPart(ctx context.Context, data []byte) error
	Complete(ctx context.Context) (PutResult, error)
	Abort(ctx context.Context) error
}

type Bucket interface {
	Backend() Backend
	Name() string

	Head(ctx context.Context, key string) (Meta, error)

	Get(ctx context.Context, key string, opts GetOptions) (*Object, error)

	Put(ctx context.Context, key string, body []byte, opts PutOptions) (PutResult, error)

	BeginMultipart(ctx context.Context, key string, attributes Attributes) (Multipart, error)

	Delete(ctx context.Context, key string) error

	DeleteMany(ctx context.Context, keys []string) (gone []string, err error)

	List(ctx context.Context, opts ListOptions) (ListPage, error)

	Copy(ctx context.Context, from, to string, opts CopyOptions) error

	Close() error
}

type Timeouts struct {
	Connect      time.Duration
	Request      time.Duration
	RetryCeiling time.Duration
	ReadRetries  int
	Stall        time.Duration
	Probes       policyline.Probes
}

func DefaultTimeouts() Timeouts { return TimeoutsOf(policyline.Defaults().Bucket) }

func TimeoutsOf(b policyline.Bucket) Timeouts {
	return Timeouts{
		Connect: b.Reach, Request: b.Answer, RetryCeiling: b.Ceiling, ReadRetries: b.Retries, Stall: b.Stall,
		Probes: b.LineProbes(),
	}
}

func (t Timeouts) withDefaults() Timeouts {
	d := DefaultTimeouts()
	if t == (Timeouts{}) {
		return d
	}
	if t.Connect <= 0 {
		t.Connect = d.Connect
	}
	if t.Request <= 0 {
		t.Request = d.Request
	}
	if t.RetryCeiling <= 0 {
		t.RetryCeiling = d.RetryCeiling
	}
	if t.ReadRetries < 0 {
		t.ReadRetries = 0
	}
	if t.Stall <= 0 {
		t.Stall = d.Stall
	}
	if t.Probes == (policyline.Probes{}) {
		t.Probes = d.Probes
	}
	return t
}

func requireToken(backend Backend, op, key, token string) error {
	if token != "" {
		return nil
	}
	return &Error{
		Kind: KindNoToken,
		Op:   op,
		Key:  key,
		Err:  fmt.Errorf("response carries no %s, so there is no CAS token", backend.tokenHeader()),
	}
}
