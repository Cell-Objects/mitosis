package worker

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"

	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
)

type Ticket interface {
	Wait(ctx context.Context) error
}

type Chunk struct {
	Data    []byte
	Ticket  Ticket
	Release func()
}

type Source interface {
	Length() int64
	Next(ctx context.Context) (Chunk, error)
	Cancel(cause error)
}

type Payload struct {
	Inline []byte
	Stream Source
}

type Sink interface {
	Write(ctx context.Context, p []byte) (int, error)
	Gone() <-chan struct{}
	End() error
	Reset(cause error)
}

var (
	ErrGate    = errors.New("refusing to send")
	ErrBody    = errors.New("the body is not whole")
	ErrLimit   = errors.New("out of room for R2")
	ErrClosing = errors.New("the node is shutting down")
	ErrExpired = errors.New("no body bytes for too long")
)

func prove(ctx context.Context, ticket Ticket) error {
	if ticket == nil {
		return nil
	}
	if err := ticket.Wait(ctx); err != nil {
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		return fmt.Errorf("%w: %w", ErrGate, err)
	}
	return nil
}

func (s *Service) take(ctx context.Context, source Source, flow *room, keep func(context.Context, []byte) error) (err error) {
	ctx, cancel := context.WithCancelCause(ctx)
	read := &reading{cancel: cancel, flow: flow}
	s.watch(read)
	defer func() {
		s.unwatch(read)
		cancel(nil)
		if err != nil {
			source.Cancel(err)
		}
	}()
	declared, got := source.Length(), int64(0)
	for {
		read.waits(s.options.Now())
		chunk, err := source.Next(ctx)
		read.moves()
		if err != nil {
			switch {
			case ctx.Err() != nil:
				return context.Cause(ctx)
			case !outcome.Ended(err):
				return fmt.Errorf("%w: %w", ErrBody, err)
			case declared >= 0 && got != declared:
				return fmt.Errorf("%w: it ended after %d of %d bytes", ErrBody, got, declared)
			}
			return nil
		}
		if err := s.takeChunk(ctx, chunk, declared, &got, keep); err != nil {
			return err
		}
	}
}

func (s *Service) takeChunk(ctx context.Context, chunk Chunk, declared int64, got *int64, keep func(context.Context, []byte) error) error {
	if chunk.Release != nil {
		defer chunk.Release()
	}
	*got += int64(len(chunk.Data))
	if declared >= 0 && *got > declared {
		return fmt.Errorf("%w: it has more than its %d bytes", ErrBody, declared)
	}
	if err := prove(ctx, chunk.Ticket); err != nil {
		return err
	}
	if err := keep(ctx, chunk.Data); err != nil {
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		return err
	}
	return nil
}

type Body struct {
	Length int64

	body  io.ReadCloser
	once  sync.Once
	after func()
}

func (b *Body) Close() {
	b.once.Do(func() {
		_ = b.body.Close()
		b.after()
	})
}

const sendBuffer = 64 << 10

func (b *Body) Send(ctx context.Context, sink Sink) error {
	defer b.Close()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	defer context.AfterFunc(ctx, b.Close)()
	done := make(chan struct{})
	defer close(done)
	go func() {
		select {
		case <-sink.Gone():
			cancel()
		case <-done:
		}
	}()
	err := b.copy(ctx, sink)
	if err != nil {
		sink.Reset(err)
		return err
	}
	return sink.End()
}

func (b *Body) copy(ctx context.Context, sink Sink) error {
	buffer, sent := make([]byte, min(b.Length+1, sendBuffer)), int64(0)
	for {
		n, err := b.body.Read(buffer)
		if sent += int64(n); sent > b.Length {
			return fmt.Errorf("%w: it has more than its %d bytes", ErrBody, b.Length)
		}
		if n > 0 {
			if _, err := sink.Write(ctx, buffer[:n]); err != nil {
				return err
			}
		}
		switch {
		case outcome.Ended(err) && sent < b.Length:
			return fmt.Errorf("%w: it ended after %d of %d bytes", ErrBody, sent, b.Length)
		case outcome.Ended(err):
			return nil
		case err != nil && ctx.Err() != nil:
			return context.Cause(ctx)
		case err != nil:
			return err
		}
	}
}
