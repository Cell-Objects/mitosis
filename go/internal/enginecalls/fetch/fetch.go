package fetch

import (
	"context"
	"errors"
	"log/slog"

	"github.com/Cell-Objects/mitosis-go/go/internal/cellhost"
	"github.com/Cell-Objects/mitosis-go/go/internal/egress/dial"
	egress "github.com/Cell-Objects/mitosis-go/go/internal/egress/fetch"
	"github.com/Cell-Objects/mitosis-go/go/internal/egress/gate"
	"github.com/Cell-Objects/mitosis-go/go/internal/egress/stream"
	"github.com/Cell-Objects/mitosis-go/go/internal/engine/conn"
	"github.com/Cell-Objects/mitosis-go/go/internal/engine/wire"
	"github.com/Cell-Objects/mitosis-go/go/internal/enginecalls/body"
	"github.com/Cell-Objects/mitosis-go/go/internal/enginecalls/hold"
	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/parts"
)

type Client interface {
	Do(ctx context.Context, r *egress.Request) (*egress.Response, error)
}

type Options struct {
	Client Client                                `required:"makes the fetch"`
	Gate   hold.Gate                             `required:"holds the fetch until the caller's saves are safe"`
	Tenant func(caller *cellhost.Request) string `required:"keeps one customer's connections and limits from another's"`
	Log    *slog.Logger
}

func Register(host *cellhost.Host, options Options) {
	parts.Must(options)
	if options.Log == nil {
		options.Log = slog.Default()
	}
	host.HandleRequests(cellhost.KindFetch, &handler{options})
}

type handler struct{ Options }

func reply(r *cellhost.Request, m *wire.FetchReply) error {
	return r.Reply(&wire.ToEngine{Msg: &wire.ToEngine_FetchReply{FetchReply: m}})
}

func (h *handler) Serve(ctx context.Context, r *cellhost.Request) {
	call := r.Message.GetFetch()
	ctx, span := traceBegin(ctx, r, call)
	if ticket := call.GetTicket(); ticket != nil {
		if fault := hold.Check(ctx, h.Gate, r, ticket); fault != nil {
			body.Refuse(r, call.GetBody())
			traceEnd(span, "held_back", nil, fault, nil)
			_ = reply(r, &wire.FetchReply{Error: fault})
			return
		}
	}
	request := &egress.Request{
		Pass:   gate.Ungated,
		Tenant: h.Tenant(r),
		Method: call.GetHead().GetMethod(), URL: call.GetHead().GetUrl(), Header: body.Headers(call.GetHead().GetHeaders()),
	}
	switch call.GetRedirect() {
	case wire.RedirectMode_REDIRECT_MODE_MANUAL:
		request.Redirect = egress.Manual
	case wire.RedirectMode_REDIRECT_MODE_ERROR:
		request.Redirect = egress.Fail
	case wire.RedirectMode_REDIRECT_MODE_UNSPECIFIED, wire.RedirectMode_REDIRECT_MODE_FOLLOW:
	}
	if call.RedirectsLeft != nil {
		request.Budget = &egress.Budget{Limit: call.GetRedirectsLeft(), Remaining: call.GetRedirectsLeft()}
	}
	followed := func() uint32 {
		if request.Budget == nil {
			return 0
		}
		return request.Budget.Limit - request.Budget.Remaining
	}
	claimed, present, err := outcome.Get(body.Claim(r, call.GetBody()))
	inline, upload := claimed.Inline, claimed.Stream
	switch {
	case err != nil:
		traceEnd(span, "bad_body", nil, nil, err)
		_ = reply(r, &wire.FetchReply{Error: &wire.Error{Kind: wire.ErrorKind_ERROR_KIND_INVALID_ARGUMENT, Message: err.Error()}})
		return
	case upload != nil:
		request.Body = &egress.Body{Stream: &source{handler: h, request: r, stream: upload}}
	case present:
		request.Body = &egress.Body{Bytes: inline}
	}

	response, err := h.Client.Do(ctx, request)
	if err != nil {
		fault := failure(ctx, err)
		h.Log.Debug("a fetch failed", "event", "fetch_failed", "cell", r.Cell(), "req_id", r.ReqID(),
			logline.ErrorText(fault.GetKind().String()), "cause", errors.Unwrap(err))
		traceEnd(span, "failed", nil, fault, err)
		_ = reply(r, &wire.FetchReply{Error: fault, Redirects: followed()})
		return
	}
	traceEnd(span, "answered", response, nil, nil)
	sending, err := body.Open(r, body.Out{Stream: response.Body, Length: -1})
	if err != nil {
		response.Body.Cancel(err)
		_ = reply(r, &wire.FetchReply{Error: &wire.Error{Kind: wire.ErrorKind_ERROR_KIND_INTERNAL, Message: err.Error()}})
		return
	}
	answer := &wire.HttpResponse{
		Head: &wire.HttpResponseHead{Status: uint32(response.Status), Headers: body.WireHeaders(response.Header)},
		Body: sending.Body,
	}
	if err := reply(r, &wire.FetchReply{Response: answer, Redirects: uint32(response.Redirects)}); err != nil {
		response.Body.Cancel(err)
		sending.Abandon(wire.StreamCode_STREAM_CODE_DISCONNECTED, "the engine is gone")
		return
	}
	sending.Pump(context.Background(), func(gone error) {
		if gone == nil {
			gone = errors.New("the handler stopped reading")
		}
		response.Body.Cancel(gone)
	}, resetCode)
}

func resetCode(err error) wire.StreamCode {
	var stream *conn.StreamError
	if errors.As(err, &stream) {
		return stream.Code
	}
	return wire.StreamCode_STREAM_CODE_UPSTREAM
}

func failure(ctx context.Context, err error) *wire.Error {
	if ctx.Err() != nil {
		var withdrawn *conn.AbortedError
		if errors.As(context.Cause(ctx), &withdrawn) {
			return &wire.Error{Kind: wire.ErrorKind_ERROR_KIND_CANCELLED, Message: "fetch: the request was aborted"}
		}
		return &wire.Error{Kind: wire.ErrorKind_ERROR_KIND_DISCONNECTED, Message: "the engine is gone"}
	}
	var (
		denied  *dial.Denied
		limit   *dial.LimitError
		length  *stream.LengthError
		refusal *gate.Refusal
		failed  *egress.Error
	)
	kind := wire.ErrorKind_ERROR_KIND_UPSTREAM
	switch {
	case errors.As(err, &denied):
		return &wire.Error{Kind: wire.ErrorKind_ERROR_KIND_EGRESS_DENIED, Message: "fetch failed: " + denied.Error()}
	case errors.As(err, &limit):
		kind = wire.ErrorKind_ERROR_KIND_UPSTREAM
	case errors.As(err, &refusal):
		kind = wire.ErrorKind_ERROR_KIND_GATE_REFUSED
	case errors.As(err, &length):
		kind = wire.ErrorKind_ERROR_KIND_INVALID_ARGUMENT
	case errors.As(err, &failed) && failed.Kind == egress.BadRequest:
		kind = wire.ErrorKind_ERROR_KIND_INVALID_ARGUMENT
	case errors.As(err, &failed) && failed.Kind == egress.OverBudget:
		kind = wire.ErrorKind_ERROR_KIND_SUBREQUEST_LIMIT
	case errors.As(err, &failed) && failed.Kind == egress.Aborted:
		kind = wire.ErrorKind_ERROR_KIND_CANCELLED
	}
	return &wire.Error{Kind: kind, Message: err.Error()}
}

type source struct {
	handler *handler
	request *cellhost.Request
	stream  *conn.RecvStream
}

func (s *source) Next(ctx context.Context) (stream.Chunk, error) {
	for {
		chunk, err := s.stream.Next(ctx)
		if err != nil {
			return stream.Chunk{}, err
		}
		out := stream.Chunk{Data: chunk.Data, Release: chunk.Release}
		if chunk.Ticket != nil {
			out.Proof = proof{source: s, ticket: chunk.Ticket}
		}
		if len(chunk.Data) == 0 && chunk.Ticket == nil {
			chunk.Release()
			continue
		}
		return out, nil
	}
}

func (s *source) Length() int64 { return s.stream.Length() }

func (s *source) Cancel(cause error) {
	code := wire.StreamCode_STREAM_CODE_UPSTREAM
	var failed *egress.Error
	switch {
	case errors.Is(cause, stream.ErrFinished), outcome.Ended(cause):
		code = wire.StreamCode_STREAM_CODE_FINISHED
	case errors.As(cause, &failed) && failed.Kind == egress.Aborted:
		code = wire.StreamCode_STREAM_CODE_CANCELLED
	}
	var length *stream.LengthError
	if errors.As(cause, &length) {
		code = wire.StreamCode_STREAM_CODE_LENGTH_MISMATCH
	}
	s.stream.Cancel(code)
}

type proof struct {
	source *source
	ticket *wire.Ticket
}

func (p proof) Wait(ctx context.Context) error {
	if fault := hold.Check(ctx, p.source.handler.Gate, p.source.request, p.ticket); fault != nil {
		reason := gate.Rejected
		if fault.GetKind() == wire.ErrorKind_ERROR_KIND_DURABILITY_UNPROVEN {
			reason = gate.Unproven
		}
		return &gate.Refusal{Reason: reason, Detail: fault.GetMessage()}
	}
	return nil
}
