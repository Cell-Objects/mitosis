package r2

import (
	"context"
	"errors"
	"slices"
	"sync"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/bucket"
)

const (
	abortBound    = 30 * time.Second
	abortRetryFor = 24 * time.Hour
	abortsKept    = 1024
)

type Upload struct {
	store     *Store
	to        target
	key       string
	request   PutRequest
	multipart bucket.Multipart
	size      uint64
	over      bool
}

func (s *Store) BeginUpload(ctx context.Context, bucketName, key string, request PutRequest) (*Upload, error) {
	attributes, err := request.envelope(request.Verify).attributes()
	if err != nil {
		return nil, err
	}
	to, err := s.target(ctx, bucketName)
	if err != nil {
		return nil, err
	}
	multipart, err := to.store.BeginBlobMultipart(ctx, to.scope+key, attributes)
	if err != nil {
		return nil, to.failed(err)
	}
	return &Upload{store: s, to: to, key: key, request: request, multipart: multipart}, nil
}

var errUploadOver = errors.New("the upload is already completed or aborted")

func (u *Upload) PutPart(ctx context.Context, label string, body []byte) error {
	if u.over {
		return errUploadOver
	}
	if err := u.multipart.PutPart(ctx, body); err != nil {
		return u.to.failedIn(label, err)
	}
	u.size += uint64(len(body))
	return nil
}

func (u *Upload) Complete(ctx context.Context, label string) (Object, error) {
	if u.over {
		return Object{}, errUploadOver
	}
	result, err := u.multipart.Complete(ctx)
	if err != nil {
		return Object{}, u.to.failedIn(label, err)
	}
	u.over = true
	attributes, err := u.request.envelope(u.request.Verify).attributes()
	if err != nil {
		return Object{}, err
	}
	return NewObject(u.key, &bucket.Meta{
		Size: u.size, ETag: result.ETag, Version: result.Version,
		ModifiedMs: u.store.dates().UnixMilli(), Attributes: attributes,
	}, nil), nil
}

func (u *Upload) Abort(ctx context.Context) error {
	if u.over {
		return nil
	}
	u.over = true
	err := u.discard(ctx)
	if err != nil {
		u.store.keep(leftover{upload: u, since: u.store.options.Now()})
	}
	return err
}

func (u *Upload) discard(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), abortBound)
	defer cancel()
	return u.multipart.Abort(ctx)
}

type leftover struct {
	upload *Upload
	since  time.Time
}

func (s *Store) keep(l leftover) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.leftovers) == abortsKept {
		s.giveUp(s.leftovers[0])
		s.leftovers = slices.Delete(s.leftovers, 0, 1)
	}
	s.leftovers = append(s.leftovers, l)
}

func (s *Store) giveUp(l leftover) {
	s.options.Logger.Error("an R2 upload could not be aborted: its parts stay in the bucket",
		"bucket", l.upload.to.store.Name(), "key", l.upload.to.scope+l.upload.key)
}

func (s *Store) RetryAborts(ctx context.Context) int {
	s.mu.Lock()
	waiting := s.leftovers
	s.leftovers = nil
	s.mu.Unlock()
	var wait sync.WaitGroup
	slots := make(chan struct{}, 8)
	for _, l := range waiting {
		slots <- struct{}{}
		wait.Go(func() {
			defer func() { <-slots }()
			if ctx.Err() == nil && l.upload.discard(ctx) == nil {
				return
			}
			if s.options.Now().Sub(l.since) >= abortRetryFor {
				s.giveUp(l)
				return
			}
			s.keep(l)
		})
	}
	wait.Wait()
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.leftovers)
}

func Holds(length int64) int64 {
	if length < 0 {
		return streamPart
	}
	return min(length, streamPart)
}

func putLabel(key string) string { return "R2 put of " + key }
