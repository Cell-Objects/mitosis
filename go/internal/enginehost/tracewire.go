package enginehost

import (
	"context"
	"log/slog"
	"strings"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	"github.com/Cell-Objects/mitosis-go/go/internal/engine/conn"
	"github.com/Cell-Objects/mitosis-go/go/internal/engine/registry"
	"github.com/Cell-Objects/mitosis-go/go/internal/engine/wire"
	"github.com/Cell-Objects/mitosis-go/go/internal/trace"
)

type envelope interface {
	proto.Message
	GetSeq() uint64
	GetCell() string
	GetEpoch() uint64
	GetReqId() uint64
	GetOp() uint64
	GetStream() *wire.StreamFrame
}

func wireTracer(engine string) func(sent bool, payload []byte) {
	if !trace.Engine.On() {
		return nil
	}
	return func(sent bool, payload []byte) {
		if !trace.Engine.On() {
			return
		}
		var m envelope = new(wire.FromEngine)
		ev := "wire.recv"
		if sent {
			m, ev = new(wire.ToEngine), "wire.send"
		}
		attrs := []slog.Attr{slog.String("engine", engine), slog.Int("size", len(payload))}
		if !trace.Engine.Asked() && leanWire(ev, m, payload, attrs) {
			return
		}
		if err := proto.Unmarshal(payload, m); err != nil {
			trace.Engine.Event(context.Background(), ev, append(attrs, trace.Err(err))...)
			return
		}
		attrs = append(attrs, slog.Uint64("seq", m.GetSeq()), trace.Cell(m.GetCell()), trace.Epoch(m.GetEpoch()),
			trace.ReqID(m.GetReqId()), trace.Op(m.GetOp()))
		r := m.ProtoReflect()
		field := r.WhichOneof(r.Descriptor().Oneofs().ByName("msg"))
		if field == nil {
			trace.Engine.Event(context.Background(), ev, append(attrs, slog.String("kind", "none"))...)
			return
		}
		attrs = append(attrs, slog.String("kind", string(field.Name())))
		if frame := m.GetStream(); frame != nil {
			attrs = append(attrs, streamFrame(frame)...)
		} else {
			attrs = append(attrs, slog.Any("msg", r.Get(field).Message().Interface()))
		}
		trace.Engine.Event(context.Background(), ev, attrs...)
	}
}

func leanWire(ev string, m envelope, payload []byte, attrs []slog.Attr) bool {
	var seq, epoch, req, op uint64
	var cell string
	var kind protowire.Number
	var body []byte
	for b := payload; len(b) > 0; {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return false
		}
		b = b[n:]
		switch {
		case typ == protowire.Fixed64Type:
			v, n := protowire.ConsumeFixed64(b)
			if n < 0 {
				return false
			}
			if num == 1 {
				seq = v
			} else if num == 5 {
				op = v
			}
			b = b[n:]
		case typ == protowire.VarintType:
			v, n := protowire.ConsumeVarint(b)
			if n < 0 {
				return false
			}
			if num == 3 {
				epoch = v
			} else if num == 4 {
				req = v
			}
			b = b[n:]
		case typ == protowire.BytesType:
			v, n := protowire.ConsumeBytes(b)
			if n < 0 {
				return false
			}
			if num == 2 {
				cell = string(v)
			} else {
				kind, body = num, v
			}
			b = b[n:]
		default:
			return false
		}
	}
	field := m.ProtoReflect().Descriptor().Fields().ByNumber(kind)
	if field == nil {
		return false
	}
	attrs = append(attrs, slog.Uint64("seq", seq), trace.Cell(cell), trace.Epoch(epoch), trace.ReqID(req), trace.Op(op),
		slog.String("kind", string(field.Name())))
	if field.Name() == "stream" {
		frame := new(wire.StreamFrame)
		if proto.Unmarshal(body, frame) != nil {
			return false
		}
		attrs = append(attrs, streamFrame(frame)...)
	}
	trace.Engine.Event(context.Background(), ev, attrs...)
	return true
}

func streamFrame(frame *wire.StreamFrame) []slog.Attr {
	attrs := []slog.Attr{trace.Stream(frame.GetHandle())}
	r := frame.ProtoReflect()
	which := r.WhichOneof(r.Descriptor().Oneofs().ByName("frame"))
	if which == nil {
		return append(attrs, slog.String("frame", "none"))
	}
	attrs = append(attrs, slog.String("frame", string(which.Name())))
	if data := frame.GetData(); data != nil {
		return append(attrs, slog.Uint64("chunk", data.GetSeq()), slog.Int("len", len(data.GetInline())),
			slog.Bool("ticket", data.GetTicket() != nil))
	}
	return append(attrs, slog.Any("msg", r.Get(which).Message().Interface()))
}

func (e *Engine) traceEnv() []string {
	if !trace.Enabled() {
		return e.spec.Env
	}
	e.mu.Lock()
	run := e.runs + 1
	e.mu.Unlock()
	return trace.ChildEnv(e.spec.Env, e.spec.ID, run)
}

func traceInbound(ctx context.Context, engine string, m *wire.FromEngine) context.Context {
	if !trace.Engine.On() {
		return ctx
	}
	r := m.ProtoReflect()
	kind := "none"
	if field := r.WhichOneof(r.Descriptor().Oneofs().ByName("msg")); field != nil {
		kind = string(field.Name())
	}
	return trace.Engine.Mark(ctx, "engine.inbound", slog.String("engine", engine), slog.String("kind", kind),
		trace.Cell(m.GetCell()), trace.Epoch(m.GetEpoch()), trace.ReqID(m.GetReqId()), trace.Op(m.GetOp()))
}

func (e *Engine) unanswered(instance *Instance, m *wire.FromEngine, kind wire.ErrorKind) {
	e.unansweredCount.Add(1)
	level := slog.LevelError
	if kind == wire.ErrorKind_ERROR_KIND_CANCELLED {
		level = slog.LevelDebug
	}
	e.log.Log(context.Background(), level, "a handler gave no answer to an engine request; the connection answered for it",
		"event", "engine_request_unanswered", "engine", instance.ID, "request", KindOf(m), "cell", m.GetCell(),
		"req_id", m.GetReqId(), "op", m.GetOp(), "kind", kind.String())
	if trace.Engine.On() {
		trace.Engine.Event(context.Background(), "engine.unanswered", slog.String("engine", instance.ID), slog.String("kind", KindOf(m)),
			trace.Cell(m.GetCell()), trace.Epoch(m.GetEpoch()), trace.ReqID(m.GetReqId()), trace.Op(m.GetOp()), slog.String("answer", kind.String()))
	}
}

func valid(envelope []byte) *conn.Refusal {
	p := registry.Valid(envelope)
	if p != nil && strings.HasPrefix(p.Field, "init_reply") {
		return nil
	}
	return conn.Invalid(p)
}

func (e *Engine) addressed(m *wire.FromEngine) *registry.Problem {
	if cell := m.GetCpuLimitHit().GetCell(); cell != "" && !e.options.Allowed(cell) {
		return &registry.Problem{Reason: registry.WrongPlace, Field: "cpu_limit_hit.cell"}
	}
	return registry.Addressed(m)
}

func (e *Engine) invalid(instance *Instance, m *wire.FromEngine, why *conn.Refusal) {
	e.invalidCounts[why.Reason].Add(1)
	kind := registry.FromEngine[registry.KindOf(m)]
	level := slog.LevelWarn
	if kind.Invalid == registry.Lost {
		level = slog.LevelError
	}
	e.log.Log(context.Background(), level, "an engine message is not valid", "event", "engine_invalid_message", "engine", instance.ID,
		"message", kind.Name, "reason", why.Reason.String(), "problem", why.Text, "cell", m.GetCell(), "epoch", m.GetEpoch(),
		"req_id", m.GetReqId(), "op", m.GetOp())
	if trace.Engine.On() {
		trace.Engine.Event(context.Background(), "engine.invalid_message", slog.String("engine", instance.ID), slog.String("kind", kind.Name),
			slog.Int("reason", int(why.Reason)), slog.String("reason_name", why.Reason.String()), slog.String("field", why.Text),
			trace.Cell(m.GetCell()), trace.Epoch(m.GetEpoch()), trace.ReqID(m.GetReqId()), trace.Op(m.GetOp()))
	}
	e.options.Invalid(instance, m, why)
}

func (e *Engine) Invalid() map[string]uint64 {
	counts := map[string]uint64{}
	for reason := range e.invalidCounts {
		if n := e.invalidCounts[reason].Load(); n > 0 {
			counts[registry.Reason(reason).String()] = n
		}
	}
	return counts
}

func (e *Engine) Unanswered() uint64 { return e.unansweredCount.Load() }
