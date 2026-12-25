package r2

import (
	"context"
	"errors"
	"log/slog"
	"maps"

	"github.com/Cell-Objects/mitosis-go/go/internal/cellhost"
	"github.com/Cell-Objects/mitosis-go/go/internal/engine/conn"
	"github.com/Cell-Objects/mitosis-go/go/internal/engine/wire"
	"github.com/Cell-Objects/mitosis-go/go/internal/enginecalls/body"
	"github.com/Cell-Objects/mitosis-go/go/internal/enginecalls/hold"
	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/parts"
	store "github.com/Cell-Objects/mitosis-go/go/internal/r2"
	"github.com/Cell-Objects/mitosis-go/go/internal/r2/worker"
)

type Service interface {
	Head(ctx context.Context, c worker.Caller, bucket, key string) ([]byte, error)
	Get(ctx context.Context, c worker.Caller, bucket, key string, options []byte) ([]byte, *worker.Body, error)
	List(ctx context.Context, c worker.Caller, bucket string, options []byte) ([]byte, error)
	Delete(ctx context.Context, c worker.Caller, bucket string, keys []string, ticket worker.Ticket) error
	Put(ctx context.Context, c worker.Caller, bucket, key string, options []byte, body worker.Payload, ticket worker.Ticket) ([]byte, error)
	CreateUpload(ctx context.Context, c worker.Caller, bucket, key string, options []byte, ticket worker.Ticket) ([]byte, error)
	ResumeUpload(ctx context.Context, c worker.Caller, bucket, key, id string) ([]byte, error)
	UploadPart(ctx context.Context, c worker.Caller, bucket, id string, number uint32, body worker.Payload, ticket worker.Ticket) ([]byte, error)
	CompleteUpload(ctx context.Context, c worker.Caller, bucket, id string, numbers []uint32, ticket worker.Ticket) ([]byte, error)
	AbortUpload(ctx context.Context, c worker.Caller, bucket, id string, ticket worker.Ticket) error
	Open(c worker.Caller, opener string, config store.RemoteConfig) (string, error)
	Owns(c worker.Caller, bucket, key, id string) error
}

type Options struct {
	Service Service                                          `required:"serves the buckets"`
	Gate    hold.Gate                                        `required:"holds a write until the caller's saves are safe"`
	Caller  func(r *cellhost.Request) (worker.Caller, error) `required:"says which buckets the calling Worker may use"`
	Log     *slog.Logger
}

func Register(host *cellhost.Host, options Options) {
	parts.Must(options)
	if options.Log == nil {
		options.Log = slog.Default()
	}
	host.HandleRequests(cellhost.KindR2, &handler{options})
}

type handler struct{ Options }

type refusedError struct{ fault *wire.Error }

func (e *refusedError) Error() string { return e.fault.GetMessage() }

type ticket struct {
	handler *handler
	request *cellhost.Request
	ticket  *wire.Ticket
}

func (t ticket) Wait(ctx context.Context) error {
	if fault := hold.Check(ctx, t.handler.Gate, t.request, t.ticket); fault != nil {
		return &refusedError{fault}
	}
	return nil
}

func (h *handler) ticket(r *cellhost.Request, t *wire.Ticket) worker.Ticket {
	if t == nil {
		return nil
	}
	return ticket{handler: h, request: r, ticket: t}
}

type source struct {
	handler *handler
	request *cellhost.Request
	stream  *conn.RecvStream
}

func (s *source) Length() int64 { return s.stream.Length() }

func (s *source) Next(ctx context.Context) (worker.Chunk, error) {
	chunk, err := s.stream.Next(ctx)
	if err != nil {
		return worker.Chunk{}, err
	}
	return worker.Chunk{Data: chunk.Data, Ticket: s.handler.ticket(s.request, chunk.Ticket), Release: chunk.Release}, nil
}

func (s *source) Cancel(cause error) {
	code := wire.StreamCode_STREAM_CODE_UPSTREAM
	var refused *refusedError
	switch {
	case errors.As(cause, &refused):
		code = wire.StreamCode_STREAM_CODE_GATE_REFUSED
	case errors.Is(cause, worker.ErrLimit):
		code = wire.StreamCode_STREAM_CODE_LIMIT
	case errors.Is(cause, worker.ErrClosing):
		code = wire.StreamCode_STREAM_CODE_SHUTTING_DOWN
	case errors.Is(cause, worker.ErrExpired):
		code = wire.StreamCode_STREAM_CODE_EXPIRED
	case errors.Is(cause, worker.ErrBody):
		code = wire.StreamCode_STREAM_CODE_LENGTH_MISMATCH
	case errors.Is(cause, context.Canceled):
		code = wire.StreamCode_STREAM_CODE_CANCELLED
	}
	s.stream.Cancel(code)
}

func (h *handler) payload(r *cellhost.Request, b *wire.Body) (worker.Payload, error) {
	claimed, _, err := outcome.Get(body.Claim(r, b))
	inline, stream := claimed.Inline, claimed.Stream
	switch {
	case err != nil:
		return worker.Payload{}, err
	case stream != nil:
		return worker.Payload{Stream: &source{handler: h, request: r, stream: stream}}, nil
	}
	if inline == nil {
		inline = []byte{}
	}
	return worker.Payload{Inline: inline}, nil
}

type sink struct{ out *conn.SendStream }

func (s sink) Write(ctx context.Context, p []byte) (int, error) { return s.out.Write(ctx, p) }
func (s sink) Gone() <-chan struct{}                            { return s.out.Gone() }
func (s sink) End() error                                       { return s.out.End() }

func (s sink) Reset(cause error) {
	code := wire.StreamCode_STREAM_CODE_UPSTREAM
	if errors.Is(cause, worker.ErrClosing) {
		code = wire.StreamCode_STREAM_CODE_SHUTTING_DOWN
	}
	s.out.Reset(code, cause.Error())
}

func (h *handler) Serve(ctx context.Context, r *cellhost.Request) {
	op := r.Message.GetR2()
	ctx, span := traceBegin(ctx, r, op)
	var answered *wire.R2Reply
	defer func() { traceEnd(span, answered) }()
	reply := func(m *wire.R2Reply) error {
		answered = m
		return r.Reply(&wire.ToEngine{Msg: &wire.ToEngine_R2Reply{R2Reply: m}})
	}
	announced := op.GetPut().GetBody()
	if part := op.GetMpPart(); part != nil {
		announced = part.GetBody()
	}
	caller, err := h.Caller(r)
	if err != nil {
		body.Refuse(r, announced)
		_ = reply(&wire.R2Reply{Error: &wire.Error{Kind: wire.ErrorKind_ERROR_KIND_EGRESS_DENIED, Message: err.Error()}})
		return
	}
	bucket, held := op.GetBucket(), h.ticket(r, op.GetTicket())
	if remote := op.GetRemote(); remote != nil {
		bucket, err = h.open(&caller, remote)
		traceNamed(ctx, bucket, err)
		if err != nil {
			body.Refuse(r, announced)
			_ = reply(&wire.R2Reply{Error: &wire.Error{Kind: wire.ErrorKind_ERROR_KIND_EGRESS_DENIED, Message: err.Error()}})
			return
		}
	}
	own := func(key, id string) error {
		return h.Service.Owns(caller, bucket, key, id)
	}
	var (
		result []byte
		object *worker.Body
	)
	switch op := op.GetOp().(type) {
	case *wire.R2Op_Head:
		result, err = h.Service.Head(ctx, caller, bucket, op.Head.GetKey())
	case *wire.R2Op_Get:
		result, object, err = h.Service.Get(ctx, caller, bucket, op.Get.GetKey(), op.Get.GetOptionsJson())
	case *wire.R2Op_List:
		result, err = h.Service.List(ctx, caller, bucket, op.List.GetOptionsJson())
	case *wire.R2Op_Delete:
		err = h.Service.Delete(ctx, caller, bucket, op.Delete.GetKeys(), held)
	case *wire.R2Op_Put:
		var payload worker.Payload
		if payload, err = h.payload(r, op.Put.GetBody()); err == nil {
			result, err = h.Service.Put(ctx, caller, bucket, op.Put.GetKey(), op.Put.GetOptionsJson(), payload, held)
		}
	case *wire.R2Op_MpBegin:
		result, err = h.Service.CreateUpload(ctx, caller, bucket, op.MpBegin.GetKey(), op.MpBegin.GetOptionsJson(), held)
	case *wire.R2Op_MpResume:
		result, err = h.Service.ResumeUpload(ctx, caller, bucket, op.MpResume.GetKey(), op.MpResume.GetUploadId())
	case *wire.R2Op_MpPart:
		if err = own(op.MpPart.GetKey(), op.MpPart.GetUploadId()); err != nil {
			body.Refuse(r, op.MpPart.GetBody())
			break
		}
		var payload worker.Payload
		if payload, err = h.payload(r, op.MpPart.GetBody()); err == nil {
			result, err = h.Service.UploadPart(ctx, caller, bucket, op.MpPart.GetUploadId(), op.MpPart.GetPartNumber(), payload, held)
		}
	case *wire.R2Op_MpComplete:
		if err = own(op.MpComplete.GetKey(), op.MpComplete.GetUploadId()); err == nil {
			result, err = h.Service.CompleteUpload(ctx, caller, bucket, op.MpComplete.GetUploadId(), op.MpComplete.GetPartNumbers(), held)
		}
	case *wire.R2Op_MpAbort:
		if own(op.MpAbort.GetKey(), op.MpAbort.GetUploadId()) == nil {
			err = h.Service.AbortUpload(ctx, caller, bucket, op.MpAbort.GetUploadId(), held)
		}
	default:
		err = errors.New("the R2 call names no operation")
	}
	if err != nil {
		fault := failure(ctx, err)
		h.Log.Debug("an R2 call failed", "event", "r2_failed", "cell", r.Cell(), "bucket", bucket, logline.ErrorText(fault.GetKind().String()), "reason", fault.GetMessage())
		_ = reply(&wire.R2Reply{Error: fault})
		return
	}
	if object == nil {
		_ = reply(&wire.R2Reply{ResultJson: result})
		return
	}
	out, err := r.Node.OpenStream(r.Owner(), object.Length)
	if err != nil {
		object.Close()
		_ = reply(&wire.R2Reply{Error: &wire.Error{Kind: wire.ErrorKind_ERROR_KIND_INTERNAL, Message: "the object's body: " + err.Error()}})
		return
	}
	if err := reply(&wire.R2Reply{ResultJson: result, Body: &wire.Body{Kind: &wire.Body_Stream{Stream: out.Handle()}}}); err != nil {
		object.Close()
		out.Reset(wire.StreamCode_STREAM_CODE_DISCONNECTED, "the engine is gone")
		return
	}
	_ = object.Send(context.Background(), sink{out})
}

func (h *handler) open(caller *worker.Caller, remote *wire.R2RemoteBucket) (string, error) {
	region := remote.GetRegion()
	if region == "" {
		region = "auto"
	}
	name, err := h.Service.Open(*caller, remote.GetOpener(), store.RemoteConfig{
		Binding: remote.GetBinding(), Endpoint: remote.GetEndpoint(), Bucket: remote.GetBucket(), Region: region,
		AccessKeyID: remote.GetAccessKeyId(), SecretAccessKey: remote.GetSecretAccessKey(),
	})
	if err != nil {
		return "", err
	}
	buckets := maps.Clone(caller.Buckets)
	if buckets == nil {
		buckets = map[string]bool{}
	}
	buckets[name] = true
	caller.Buckets = buckets
	return name, nil
}

func failure(ctx context.Context, err error) *wire.Error {
	var refused *refusedError
	if errors.As(err, &refused) {
		return refused.fault
	}
	if ctx.Err() != nil {
		var withdrawn *conn.AbortedError
		if errors.As(context.Cause(ctx), &withdrawn) {
			return &wire.Error{Kind: wire.ErrorKind_ERROR_KIND_CANCELLED, Message: "the R2 call was aborted"}
		}
		return &wire.Error{Kind: wire.ErrorKind_ERROR_KIND_DISCONNECTED, Message: "the engine is gone"}
	}
	kind := wire.ErrorKind_ERROR_KIND_UPSTREAM
	switch {
	case errors.Is(err, worker.ErrLimit):
		kind = wire.ErrorKind_ERROR_KIND_NODE_PRESSURED
	case errors.Is(err, worker.ErrClosing):
		kind = wire.ErrorKind_ERROR_KIND_SHUTTING_DOWN
	case errors.Is(err, worker.ErrBody):
		kind = wire.ErrorKind_ERROR_KIND_INVALID_ARGUMENT
	}
	return &wire.Error{Kind: kind, Message: err.Error()}
}
