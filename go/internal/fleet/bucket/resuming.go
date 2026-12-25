package bucket

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
)

type ResumeOptions struct {
	Stall         time.Duration
	ProgressBytes uint64
	Strikes       int
	MaxResumes    int
	Backoff       time.Duration
	Logger        *slog.Logger
}

func (o ResumeOptions) withDefaults() ResumeOptions {
	if o.Stall <= 0 {
		o.Stall = 15 * time.Second
	}
	if o.ProgressBytes == 0 {
		o.ProgressBytes = 1 << 20
	}
	if o.Strikes <= 0 {
		o.Strikes = 5
	}
	if o.MaxResumes <= 0 {
		o.MaxResumes = 1000
	}
	if o.Backoff <= 0 {
		o.Backoff = 250 * time.Millisecond
	}
	return o
}

type ResumingReader struct {
	bucket  Bucket
	key     string
	token   string
	options ResumeOptions

	ctx    context.Context
	cancel context.CancelFunc

	mu      sync.Mutex
	body    *watchedBody
	next    uint64
	end     uint64
	since   uint64
	strikes int
	resumes int
	err     error
}

type watchedBody struct {
	io.ReadCloser
	cancel  context.CancelFunc
	timer   *time.Timer
	stall   time.Duration
	stalled atomic.Bool
}

func (w *watchedBody) Read(p []byte) (int, error) {
	w.timer.Reset(w.stall)
	n, err := w.ReadCloser.Read(p)
	w.timer.Stop()
	if err != nil && !outcome.Ended(err) && w.stalled.Load() {
		err = fmt.Errorf("no body bytes for %d s", int64(w.stall/time.Second))
	}
	return n, err
}

func (w *watchedBody) Close() error {
	w.timer.Stop()
	err := w.ReadCloser.Close()
	w.cancel()
	return err
}

func OpenResuming(ctx context.Context, b Bucket, key string, opts GetOptions, options ResumeOptions) (*Object, error) {
	options = options.withDefaults()
	root, cancel := context.WithCancel(ctx)
	r := &ResumingReader{bucket: b, key: key, options: options, ctx: root, cancel: cancel}
	opts.Streaming = true
	object, body, err := r.open(opts)
	if err != nil {
		cancel()
		return nil, err
	}
	r.body = body
	r.token = object.Meta.Token
	r.next = object.Offset
	r.end = object.Offset + object.Length
	object.Body = r
	return object, nil
}

func (r *ResumingReader) open(opts GetOptions) (*Object, *watchedBody, error) {
	ctx, cancel := context.WithCancel(r.ctx)
	object, err := r.bucket.Get(ctx, r.key, opts)
	if err != nil {
		cancel()
		return nil, nil, err
	}
	body := &watchedBody{ReadCloser: object.Body, cancel: cancel, stall: r.options.Stall}
	body.timer = time.AfterFunc(r.options.Stall, func() {
		body.stalled.Store(true)
		cancel()
	})
	body.timer.Stop()
	return object, body, nil
}

func (r *ResumingReader) Resumes() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.resumes
}

func (r *ResumingReader) Read(p []byte) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.err != nil {
		return 0, r.err
	}
	if len(p) == 0 {
		return 0, nil
	}
	if r.next >= r.end {
		r.err = io.EOF
		var extra [4 << 10]byte
		if n, _ := r.body.Read(extra[:]); n > 0 {
			r.err = &Error{Kind: KindInvalidRange, Op: "read body", Key: r.key,
				Err: fmt.Errorf("the body ran past its range (byte %d + %d > %d)", r.next, n, r.end)}
		}
		return 0, r.err
	}
	for {
		if remaining := r.end - r.next; uint64(len(p)) > remaining {
			p = p[:remaining]
		}
		n, err := r.body.Read(p)
		if n > 0 {
			r.next += uint64(n)
			r.since += uint64(n)
			return n, nil
		}
		if err == nil {
			continue
		}
		if outcome.Ended(err) {
			err = fmt.Errorf("the body ended at byte %d of %d", r.next, r.end)
		}
		if err := r.resume(err); err != nil {
			r.err = err
			return 0, err
		}
	}
}

func (r *ResumingReader) fail(kind Kind, err error) error {
	return &Error{Kind: kind, Op: "read body", Key: r.key,
		Err: fmt.Errorf("%w (at byte %d of %d, after %d resumes)", err, r.next, r.end, r.resumes)}
}

func (r *ResumingReader) gone(kind Kind, what string) error {
	return &Error{Kind: kind, Op: "read body", Key: r.key,
		Err: fmt.Errorf("%s (at byte %d of %d)", what, r.next, r.end)}
}

func (r *ResumingReader) resume(cause error) error {
	_ = r.body.Close()
	for {
		if err := r.ctx.Err(); err != nil {
			return r.fail(KindOther, err)
		}
		if r.token == "" {
			return &Error{Kind: KindOther, Op: "read body", Key: r.key, Err: cause}
		}
		if r.since >= r.options.ProgressBytes {
			r.strikes = 0
		}
		r.since = 0
		if r.strikes >= r.options.Strikes || r.resumes >= r.options.MaxResumes {
			return r.fail(KindOther, cause)
		}
		if r.strikes > 0 {
			if err := sleepContext(r.ctx, r.options.Backoff<<min(r.strikes, 3)); err != nil {
				return r.fail(KindOther, err)
			}
		}
		r.strikes++
		r.resumes++
		if r.options.Logger != nil {
			r.options.Logger.Info("resuming a streamed read from its next byte",
				"event", "r2_read_resumed", "path", logline.Display(r.key), "offset", r.next, "end", r.end,
				"resumes", r.resumes, "in_a_row", r.strikes, "cause", cause)
		}
		object, body, err := r.open(GetOptions{
			Range:     Bounded(r.next, r.end-r.next),
			IfToken:   r.token,
			Streaming: true,
		})
		switch {
		case err == nil && object.Offset == r.next:
			r.body = body
			return nil
		case err == nil:
			_ = body.Close()
			cause = fmt.Errorf("a resume answered bytes %d..%d, not from %d", object.Offset, object.Offset+object.Length, r.next)
		case KindOf(err) == KindPrecondition:
			return r.gone(KindPrecondition, "the object changed while it was read")
		case KindOf(err) == KindNotFound:
			return r.gone(KindNotFound, "the object was deleted while it was read")
		default:
			cause = fmt.Errorf("resume: %w", err)
		}
	}
}

func (r *ResumingReader) Close() error {
	r.cancel()
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.err == nil {
		r.err = errReadClosed
	}
	return r.body.Close()
}

var errReadClosed = errors.New("bucket: read after Close")
