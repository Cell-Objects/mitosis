package stream

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"

	"github.com/Cell-Objects/mitosis-go/go/internal/egress/gate"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
)

type Chunk struct {
	Data    []byte
	Proof   gate.Proof
	Release func()
}

type Source interface {
	Next(ctx context.Context) (Chunk, error)
	Cancel(cause error)
}

var ErrFinished = errors.New("the consumer has all it wants")

type LengthError struct {
	Declared int64
	Got      int64
	Over     bool
}

func (e *LengthError) Error() string {
	if e.Over {
		return fmt.Sprintf("the body is longer than its declared length: %d bytes of %d", e.Got, e.Declared)
	}
	return fmt.Sprintf("the body ended before its declared length: %d bytes of %d", e.Got, e.Declared)
}

const Unknown int64 = -1

type Uploader struct {
	source   Source
	declared int64
	got      int64
	ended    bool
	release  func()
	once     sync.Once
}

func NewUploader(source Source, declared int64) *Uploader {
	return &Uploader{source: source, declared: declared}
}

func (u *Uploader) Next(ctx context.Context) ([]byte, error) {
	u.releaseLast()
	if u.ended {
		return nil, io.EOF
	}
	for {
		chunk, err := u.pull(ctx)
		if outcome.Ended(err) {
			if u.declared != Unknown && u.got != u.declared {
				return nil, &LengthError{Declared: u.declared, Got: u.got}
			}
			return nil, io.EOF
		}
		if err != nil {
			return nil, err
		}
		if len(chunk.Data) == 0 {
			release(chunk)
			continue
		}
		u.got += int64(len(chunk.Data))
		if u.declared != Unknown && u.got > u.declared {
			release(chunk)
			return nil, &LengthError{Declared: u.declared, Got: u.got, Over: true}
		}
		if u.got == u.declared {
			if err := u.end(ctx); err != nil {
				release(chunk)
				return nil, err
			}
		}
		u.release = chunk.Release
		return chunk.Data, nil
	}
}

func (u *Uploader) end(ctx context.Context) error {
	for {
		chunk, err := u.pull(ctx)
		if outcome.Ended(err) {
			u.ended = true
			return nil
		}
		if err != nil {
			return err
		}
		release(chunk)
		if n := int64(len(chunk.Data)); n > 0 {
			return &LengthError{Declared: u.declared, Got: u.got + n, Over: true}
		}
	}
}

func (u *Uploader) pull(ctx context.Context) (Chunk, error) {
	chunk, err := u.source.Next(ctx)
	if err != nil {
		return Chunk{}, err
	}
	if err := gate.Check(ctx, chunk.Proof); err != nil {
		release(chunk)
		return Chunk{}, err
	}
	return chunk, nil
}

func (u *Uploader) Cancel(cause error) {
	u.once.Do(func() { u.source.Cancel(cause) })
}

func (u *Uploader) releaseLast() {
	if u.release != nil {
		u.release()
		u.release = nil
	}
}

func release(c Chunk) {
	if c.Release != nil {
		c.Release()
	}
}
