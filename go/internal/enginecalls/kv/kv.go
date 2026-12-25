package kv

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"

	"github.com/Cell-Objects/mitosis-go/go/internal/cellhost"
	"github.com/Cell-Objects/mitosis-go/go/internal/egress/gate"
	"github.com/Cell-Objects/mitosis-go/go/internal/egress/kvblob"
	"github.com/Cell-Objects/mitosis-go/go/internal/engine/conn"
	"github.com/Cell-Objects/mitosis-go/go/internal/engine/wire"
	"github.com/Cell-Objects/mitosis-go/go/internal/enginecalls/body"
	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
	services "github.com/Cell-Objects/mitosis-go/go/internal/services/kv"
)

func Register(host *cellhost.Host, store kvblob.Store, log *slog.Logger) {
	if log == nil {
		log = slog.Default()
	}
	host.HandleRequests(cellhost.KindKvBlob, cellhost.RequestFunc(func(ctx context.Context, r *cellhost.Request) {
		ctx, span := traceBegin(ctx, r)
		result, fault := serve(ctx, store, r)
		traceEnd(span, result, fault)
		if fault != nil {
			log.Debug("a KV blob call failed", "event", "kv_blob_failed", "cell", r.Cell(), logline.ErrorText(fault.GetKind().String()), "reason", fault.GetMessage())
			result = &wire.KvBlobReply{Error: fault}
		}
		_ = r.Reply(&wire.ToEngine{Msg: &wire.ToEngine_KvBlobReply{KvBlobReply: result}})
	}))
}

func modeName(mode wire.KvBlobMode) (string, bool) {
	switch mode {
	case wire.KvBlobMode_KV_BLOB_MODE_PREPARE:
		return "prepare", true
	case wire.KvBlobMode_KV_BLOB_MODE_GET:
		return "get", true
	case wire.KvBlobMode_KV_BLOB_MODE_PUT:
		return "put", true
	case wire.KvBlobMode_KV_BLOB_MODE_SWEEP:
		return "sweep", true
	case wire.KvBlobMode_KV_BLOB_MODE_UNSPECIFIED:
		return "", false
	}
	return "", false
}

func fail(kind wire.ErrorKind, text string) (*wire.KvBlobReply, *wire.Error) {
	return nil, &wire.Error{Kind: kind, Message: text}
}

func serve(ctx context.Context, store kvblob.Store, r *cellhost.Request) (*wire.KvBlobReply, *wire.Error) {
	call := r.Message.GetKvBlob()
	if store == nil {
		body.Refuse(r, call.GetValue())
		return fail(wire.ErrorKind_ERROR_KIND_UNSUPPORTED, "KV large values need a fleet bucket")
	}
	mode, known := modeName(call.GetMode())
	fields := map[string]json.RawMessage{}
	if len(call.GetRequestJson()) > 0 && json.Unmarshal(call.GetRequestJson(), &fields) != nil || !known || r.Cell() == "" {
		body.Refuse(r, call.GetValue())
		return fail(wire.ErrorKind_ERROR_KIND_INVALID_ARGUMENT, "the KV blob request is malformed or has no cell")
	}
	fields["mode"], _ = json.Marshal(mode)
	request, _ := json.Marshal(fields)

	claimed, _, err := outcome.Get(body.Claim(r, call.GetValue()))
	value, stream := claimed.Inline, claimed.Stream
	if err != nil {
		return fail(wire.ErrorKind_ERROR_KIND_INVALID_ARGUMENT, err.Error())
	}
	if stream != nil {
		if value, err = body.ReadAll(ctx, stream, services.MaxValueBytes); err != nil {
			if errors.Is(err, body.ErrTooLarge) {
				return fail(wire.ErrorKind_ERROR_KIND_INVALID_ARGUMENT, "the KV value is over the limit")
			}
			return nil, stopped(ctx, err)
		}
	}
	reply, err := kvblob.Run(ctx, store, kvblob.Request{
		Pass: gate.Ungated, Cell: r.Cell(), Epoch: r.Epoch(), JSON: request, Value: value,
	})
	if err != nil {
		return nil, stopped(ctx, err)
	}
	if reply.Bytes == nil {
		return &wire.KvBlobReply{Result: &wire.KvBlobReply_Json{Json: reply.JSON}}, nil
	}
	sending, err := body.Open(r, body.Out{Bytes: reply.Bytes})
	if err != nil {
		return fail(wire.ErrorKind_ERROR_KIND_INTERNAL, err.Error())
	}
	if sending.Streams() {
		go sending.Pump(context.Background(), nil, func(error) wire.StreamCode { return wire.StreamCode_STREAM_CODE_UPSTREAM })
	}
	return &wire.KvBlobReply{Result: &wire.KvBlobReply_Bytes{Bytes: sending.Body}}, nil
}

func stopped(ctx context.Context, err error) *wire.Error {
	if ctx.Err() != nil {
		var withdrawn *conn.AbortedError
		if errors.As(context.Cause(ctx), &withdrawn) {
			return &wire.Error{Kind: wire.ErrorKind_ERROR_KIND_CANCELLED, Message: "the KV blob call was aborted"}
		}
		return &wire.Error{Kind: wire.ErrorKind_ERROR_KIND_DISCONNECTED, Message: "the engine is gone"}
	}
	return &wire.Error{Kind: wire.ErrorKind_ERROR_KIND_UPSTREAM, Message: err.Error()}
}
