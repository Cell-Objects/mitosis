package r2

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/Cell-Objects/mitosis-go/go/internal/cellhost"
	"github.com/Cell-Objects/mitosis-go/go/internal/engine/wire"
	"github.com/Cell-Objects/mitosis-go/go/internal/trace"
)

func traceBegin(ctx context.Context, r *cellhost.Request, op *wire.R2Op) (context.Context, *trace.Span) {
	if !trace.Egress.On() {
		return ctx, nil
	}
	in := map[string]any{"op": opName(op), "bucket": op.GetBucket()}
	if remote := op.GetRemote(); remote != nil {
		in["opener"], in["binding"] = remote.GetOpener(), remote.GetBinding()
	}
	switch op := op.GetOp().(type) {
	case *wire.R2Op_Head:
		in["key"] = op.Head.GetKey()
	case *wire.R2Op_Get:
		in["key"], in["options"] = op.Get.GetKey(), string(op.Get.GetOptionsJson())
	case *wire.R2Op_List:
		in["options"] = string(op.List.GetOptionsJson())
	case *wire.R2Op_Delete:
		in["keys"] = op.Delete.GetKeys()
	case *wire.R2Op_Put:
		in["key"], in["options"], in["body"] = op.Put.GetKey(), string(op.Put.GetOptionsJson()), bodyOf(op.Put.GetBody())
	case *wire.R2Op_MpBegin:
		in["key"], in["options"] = op.MpBegin.GetKey(), string(op.MpBegin.GetOptionsJson())
	case *wire.R2Op_MpResume:
		in["key"], in["upload_id"] = op.MpResume.GetKey(), op.MpResume.GetUploadId()
	case *wire.R2Op_MpPart:
		in["key"], in["upload_id"], in["part"], in["body"] = op.MpPart.GetKey(), op.MpPart.GetUploadId(), op.MpPart.GetPartNumber(), bodyOf(op.MpPart.GetBody())
	case *wire.R2Op_MpComplete:
		in["key"], in["upload_id"], in["parts"] = op.MpComplete.GetKey(), op.MpComplete.GetUploadId(), op.MpComplete.GetPartNumbers()
	case *wire.R2Op_MpAbort:
		in["key"], in["upload_id"] = op.MpAbort.GetKey(), op.MpAbort.GetUploadId()
	default:
		in["op"] = fmt.Sprintf("%T", op)
	}
	return trace.Egress.Begin(ctx, "egress.r2", trace.Cell(r.Cell()), trace.Epoch(r.Epoch()), trace.ReqID(r.ReqID()),
		slog.Bool("ticket", op.GetTicket() != nil), trace.In(in))
}

func traceNamed(ctx context.Context, name string, err error) {
	if trace.Egress.On() {
		trace.Egress.Event(ctx, "r2.open.named", slog.String("name", name), trace.Err(err))
	}
}

func traceEnd(span *trace.Span, reply *wire.R2Reply) {
	if !span.On() {
		return
	}
	switch fault := reply.GetError(); {
	case reply == nil:
		span.End(trace.Outcome("unanswered"))
	case fault != nil:
		span.End(trace.Outcome("failed"), slog.String("kind", fault.GetKind().String()), slog.String("message", fault.GetMessage()))
	default:
		span.End(trace.Outcome("answered"), trace.Out(string(reply.GetResultJson())), slog.Bool("body", reply.GetBody() != nil))
	}
}

func opName(op *wire.R2Op) string {
	switch op.GetOp().(type) {
	case *wire.R2Op_Head:
		return "head"
	case *wire.R2Op_Get:
		return "get"
	case *wire.R2Op_List:
		return "list"
	case *wire.R2Op_Delete:
		return "delete"
	case *wire.R2Op_Put:
		return "put"
	case *wire.R2Op_MpBegin:
		return "mp_begin"
	case *wire.R2Op_MpResume:
		return "mp_resume"
	case *wire.R2Op_MpPart:
		return "mp_part"
	case *wire.R2Op_MpComplete:
		return "mp_complete"
	case *wire.R2Op_MpAbort:
		return "mp_abort"
	default:
		return fmt.Sprintf("%T", op.GetOp())
	}
}

func bodyOf(b *wire.Body) map[string]any {
	switch kind := b.GetKind().(type) {
	case *wire.Body_Inline:
		return map[string]any{"inline": len(kind.Inline)}
	case *wire.Body_Stream:
		return map[string]any{"stream": kind.Stream}
	case nil:
		return nil
	default:
		return map[string]any{"unknown": fmt.Sprintf("%T", kind)}
	}
}
