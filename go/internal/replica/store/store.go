package store

import (
	"context"
	"errors"
	"io/fs"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
)

type Metadata map[string]string

type Condition struct {
	IfAbsent bool
	IfToken  string
}

type Object struct {
	Key      string
	Size     int64
	Modified time.Time
}

type ListOptions struct {
	Prefix     string
	Delimiter  string
	StartAfter string
	Limit      int
	Token      string
}

type Page struct {
	Objects   []Object
	Prefixes  []string
	NextToken string
}

type Multipart interface {
	PutPart(ctx context.Context, part []byte) error
	Complete(ctx context.Context) error
	Abort(ctx context.Context) error
}

type Store interface {
	Get(ctx context.Context, key string) (body []byte, token string, err error)
	GetRange(ctx context.Context, key string, offset, length uint64) ([]byte, error)
	Put(ctx context.Context, key string, body []byte, metadata Metadata, condition Condition) (token string, err error)
	PutConditional(ctx context.Context, key string, body []byte, metadata Metadata, condition Condition) outcome.Write
	BeginMultipart(ctx context.Context, key string, metadata Metadata) (Multipart, error)
	List(ctx context.Context, opts ListOptions) (Page, error)
	Delete(ctx context.Context, keys []string) error
}

func Lookup(ctx context.Context, s Store, key string) outcome.Read[[]byte] {
	return Classify(s.Get(ctx, key))
}

func (c Condition) ValidateConditional() error {
	if c.IfAbsent == (c.IfToken != "") {
		return errors.New("a conditional put requires exactly one of an absent key or a version token")
	}
	return nil
}

func Classify[T any](value T, token string, err error) outcome.Read[T] {
	return outcome.Classify(value, token, err, absent)
}

func absent(err error) bool { return errors.Is(err, fs.ErrNotExist) }
