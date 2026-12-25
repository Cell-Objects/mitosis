package bucket

import (
	"context"
	"log/slog"

	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
	"github.com/Cell-Objects/mitosis-go/go/internal/trace"
)

func Classify[T any](value T, token string, err error) outcome.Read[T] {
	return outcome.Classify(value, token, err, IsNotFound)
}

func (s *Store) Lookup(ctx context.Context, key string) outcome.Read[[]byte] {
	body, token, err := s.Get(ctx, key)
	read := Classify(body, token, err)
	s.traceLookup(ctx, "bucket.lookup", key, outcome.Name(read), err)
	return read
}

func (s *Store) LookupHead(ctx context.Context, key string) outcome.Read[uint64] {
	size, token, err := s.Head(ctx, key)
	read := Classify(size, token, err)
	s.traceLookup(ctx, "bucket.lookup_head", key, outcome.Name(read), err)
	return read
}

func (s *Store) traceLookup(ctx context.Context, ev, key, name string, err error) {
	if !trace.Bucket.On() {
		return
	}
	attrs := []slog.Attr{slog.String("key", s.key(key)), trace.Outcome(name)}
	if name == "failed" {
		attrs = append(attrs, trace.Err(err))
	}
	trace.Bucket.Event(ctx, ev, attrs...)
}
