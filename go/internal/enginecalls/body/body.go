package body

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"

	"github.com/Cell-Objects/mitosis-go/go/internal/cellhost"
	"github.com/Cell-Objects/mitosis-go/go/internal/engine/conn"
	"github.com/Cell-Objects/mitosis-go/go/internal/engine/wire"
	"github.com/Cell-Objects/mitosis-go/go/internal/line"
	policyline "github.com/Cell-Objects/mitosis-go/go/internal/policy/line"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
)

const (
	InlineLimit = 64 << 10
	copyBuffer  = 64 << 10
)

func Refuse(r *cellhost.Request, b *wire.Body) {
	if handle, streamed := b.GetKind().(*wire.Body_Stream); streamed {
		_ = r.Node.Refuse(handle.Stream, r.Owner(), wire.StreamCode_STREAM_CODE_REFUSED)
	}
}

type Claimed struct {
	Inline []byte
	Stream *conn.RecvStream
}

func Claim(r *cellhost.Request, b *wire.Body) outcome.Read[Claimed] {
	switch kind := b.GetKind().(type) {
	case *wire.Body_Inline:
		data := kind.Inline
		if data == nil {
			data = []byte{}
		}
		return outcome.Found[Claimed]{Value: Claimed{Inline: data}}
	case *wire.Body_Stream:
		stream, err := r.Node.Claim(kind.Stream, r.Owner())
		if err != nil {
			return outcome.Failed[Claimed]{Err: fmt.Errorf("the request body: %w", err)}
		}
		return outcome.Found[Claimed]{Value: Claimed{Stream: stream}}
	case nil:
		return outcome.Absent[Claimed]{}
	default:
		return outcome.Failed[Claimed]{Err: fmt.Errorf("the request body is of no kind this node knows: %T", kind)}
	}
}

var ErrTooLarge = errors.New("the body is larger than its limit")

func ReadAll(ctx context.Context, stream *conn.RecvStream, limit int64) ([]byte, error) {
	if stream.Length() > limit {
		stream.Cancel(wire.StreamCode_STREAM_CODE_LIMIT)
		return nil, ErrTooLarge
	}
	var all []byte
	for {
		chunk, err := stream.Next(ctx)
		if outcome.Ended(err) {
			return all, nil
		}
		if err != nil {
			stream.Cancel(wire.StreamCode_STREAM_CODE_CANCELLED)
			return nil, err
		}
		if int64(len(all)+len(chunk.Data)) > limit {
			chunk.Release()
			stream.Cancel(wire.StreamCode_STREAM_CODE_LIMIT)
			return nil, ErrTooLarge
		}
		all = append(all, chunk.Data...)
		chunk.Release()
	}
}

type Reader struct {
	ctx    context.Context
	stream *conn.RecvStream
	code   func(cause error) wire.StreamCode

	mu     sync.Mutex
	chunk  *conn.Chunk
	rest   []byte
	closed bool
}

func NewReader(ctx context.Context, stream *conn.RecvStream, code func(cause error) wire.StreamCode) *Reader {
	return &Reader{ctx: ctx, stream: stream, code: code}
}

func (u *Reader) Length() int64 { return u.stream.Length() }

func (u *Reader) Read(p []byte) (int, error) {
	u.mu.Lock()
	defer u.mu.Unlock()
	for len(u.rest) == 0 {
		if u.closed {
			return 0, http.ErrBodyReadAfterClose
		}
		if u.chunk != nil {
			u.chunk.Release()
			u.chunk = nil
		}
		u.mu.Unlock()
		chunk, err := u.stream.Next(u.ctx)
		u.mu.Lock()
		if err != nil {
			return 0, err
		}
		if u.closed {
			chunk.Release()
			return 0, http.ErrBodyReadAfterClose
		}
		u.chunk, u.rest = chunk, chunk.Data
	}
	n := copy(p, u.rest)
	u.rest = u.rest[n:]
	return n, nil
}

func (u *Reader) Close() error {
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.closed {
		return nil
	}
	u.closed = true
	if u.chunk != nil {
		u.chunk.Release()
		u.chunk, u.rest = nil, nil
	}
	u.stream.Cancel(u.code(context.Cause(u.ctx)))
	return nil
}

func Finished(cause error) wire.StreamCode {
	if cause == nil {
		return wire.StreamCode_STREAM_CODE_FINISHED
	}
	return wire.StreamCode_STREAM_CODE_DISCONNECTED
}

type Out struct {
	Bytes  []byte
	Stream io.ReadCloser
	Length int64
}

type Sending struct {
	Body   *wire.Body
	out    *conn.SendStream
	source io.ReadCloser
}

func Open(r *cellhost.Request, body Out) (*Sending, error) {
	source := body.Stream
	switch {
	case source == nil && body.Bytes == nil:
		return &Sending{}, nil
	case source == nil && len(body.Bytes) <= InlineLimit:
		return &Sending{Body: &wire.Body{Kind: &wire.Body_Inline{Inline: body.Bytes}}}, nil
	case source == nil:
		source, body.Length = io.NopCloser(bytes.NewReader(body.Bytes)), int64(len(body.Bytes))
	case body.Length < 0:
		body.Length = -1
	}
	out, err := r.Node.OpenStream(r.Owner(), body.Length)
	if err != nil {
		_ = source.Close()
		return nil, fmt.Errorf("the response body: %w", err)
	}
	return &Sending{Body: &wire.Body{Kind: &wire.Body_Stream{Stream: out.Handle()}}, out: out, source: source}, nil
}

func (s *Sending) Streams() bool { return s.out != nil }

func (s *Sending) Abandon(code wire.StreamCode, text string) {
	if s.out != nil {
		s.out.Reset(code, text)
		_ = s.source.Close()
	}
}

func (s *Sending) Pump(ctx context.Context, gone func(error), code func(err error) wire.StreamCode) {
	if s.out == nil {
		return
	}
	out, source := s.out, s.source
	ctx, stop := context.WithCancel(ctx)
	finished := make(chan struct{})
	watched := make(chan struct{})
	go func() {
		defer close(watched)
		select {
		case <-out.Gone():
			if gone != nil {
				gone(unread(out.Err()))
			}
			stop()
		case <-ctx.Done():
		case <-finished:
			return
		}
		_ = source.Close()
	}()
	defer func() {
		close(finished)
		<-watched
		stop()
		_ = source.Close()
	}()
	buffer := make([]byte, copyBuffer)
	for {
		n, readErr := source.Read(buffer)
		if n > 0 {
			if _, err := out.Write(ctx, buffer[:n]); err != nil {
				out.Reset(code(err), "the body's reader is gone")
				return
			}
		}
		switch {
		case outcome.Ended(readErr) && ctx.Err() == nil:
			_ = out.End()
			return
		case readErr != nil:
			out.Reset(code(readErr), "the body was cut")
			return
		}
	}
}

func unread(err error) error {
	if !Cancelled(err, wire.StreamCode_STREAM_CODE_EXPIRED) {
		return err
	}
	end := policyline.OwnLimit{Whose: policyline.WorkerNotReading}
	return line.Cause(end.Error(), end, err)
}

func Cancelled(err error, code wire.StreamCode) bool {
	var stream *conn.StreamError
	return errors.As(err, &stream) && stream.Remote && stream.Code == code
}

func Headers(headers []*wire.Header) http.Header {
	header := make(http.Header, len(headers))
	for _, h := range headers {
		name := http.CanonicalHeaderKey(h.GetName())
		header[name] = append(header[name], string(h.GetValue()))
	}
	return header
}

func WireHeaders(header http.Header) []*wire.Header {
	headers := make([]*wire.Header, 0, len(header))
	for name, values := range header {
		for _, value := range values {
			headers = append(headers, &wire.Header{Name: strings.ToLower(name), Value: []byte(value)})
		}
	}
	return headers
}
