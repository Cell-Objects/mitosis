package trace

import (
	"context"
	"log/slog"
	"strings"
	"sync/atomic"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
)

type Category uint8

const (
	Engine Category = iota
	Actor
	Core
	Ingress
	Peers
	Egress
	Bucket
	Replica
	NodeLog
	Fleet
	Capture
	Cells
	JS
	WS
	Node
	CLI
	Alarm
	numCategories
)

var categoryNames = [numCategories]string{
	"engine", "actor", "core", "ingress", "peer", "egress", "bucket", "replica",
	"nodelog", "fleet", "capture", "cell", "js", "ws", "node", "cli", "alarm",
}

func (c Category) String() string {
	if c < numCategories {
		return categoryNames[c]
	}
	return "unknown"
}

func Categories() []Category {
	all := make([]Category, numCategories)
	for i := range all {
		all[i] = Category(i)
	}
	return all
}

var mask atomic.Uint64

func (c Category) On() bool { return mask.Load()&(1<<c) != 0 }

var asked atomic.Uint64

func (c Category) Asked() bool { return asked.Load()&(1<<c) != 0 }

func Enabled() bool { return mask.Load() != 0 }

func (c Category) Event(ctx context.Context, ev string, attrs ...slog.Attr) {
	if !c.On() {
		return
	}
	if s := current.Load(); s != nil {
		s.write(ctx, c, ev, attrs)
	}
}

type Span struct {
	cat    Category
	name   string
	id     string
	parent string
	began  time.Time
	ctx    context.Context
}

type spanKey struct{}

type carried struct {
	span   string
	parent string
	fields []slog.Attr
}

func carriedOf(ctx context.Context) *carried {
	if ctx == nil {
		return nil
	}
	c, _ := ctx.Value(spanKey{}).(*carried)
	return c
}

func correlated(key string) bool {
	switch key {
	case "cell", "epoch", "req_id", "core_req", "op", "stream", "peer", "generation":
		return true
	}
	return false
}

func carries(key string) bool {
	switch key {
	case "cell", "epoch", "peer", "generation":
		return true
	}
	return false
}

func merge(base []slog.Attr, attrs []slog.Attr) []slog.Attr {
	out := append([]slog.Attr(nil), base...)
next:
	for _, a := range attrs {
		if !carries(a.Key) {
			continue
		}
		for i := range out {
			if out[i].Key == a.Key {
				out[i] = a
				continue next
			}
		}
		out = append(out, a)
	}
	return out
}

func With(ctx context.Context, attrs ...slog.Attr) context.Context {
	if !Enabled() {
		return ctx
	}
	parent := carriedOf(ctx)
	next := &carried{fields: merge(nil, attrs)}
	if parent != nil {
		next.span, next.parent = parent.span, parent.parent
		next.fields = merge(parent.fields, attrs)
	}
	return context.WithValue(ctx, spanKey{}, next)
}

func Carry(into, from context.Context) context.Context {
	if !Enabled() {
		return into
	}
	if c := carriedOf(from); c != nil {
		return context.WithValue(into, spanKey{}, c)
	}
	return into
}

func SpanOf(ctx context.Context) string {
	if c := carriedOf(ctx); c != nil {
		return c.span
	}
	return ""
}

var spanSeq atomic.Uint64

func (c Category) Begin(ctx context.Context, name string, attrs ...slog.Attr) (context.Context, *Span) {
	if !c.On() {
		return ctx, nil
	}
	return c.begin(ctx, name, attrs, true)
}

func (c Category) begin(ctx context.Context, name string, attrs []slog.Attr, ends bool) (context.Context, *Span) {
	if ctx == nil {
		ctx = context.Background()
	}
	s := current.Load()
	prefix := "-"
	if s != nil {
		prefix = s.spanPrefix
	}
	next := &carried{span: prefix + "-" + uitoa(spanSeq.Add(1))}
	if parent := carriedOf(ctx); parent != nil {
		next.parent = parent.span
		next.fields = merge(parent.fields, attrs)
	} else {
		next.fields = merge(nil, attrs)
	}
	ctx = context.WithValue(ctx, spanKey{}, next)
	span := &Span{cat: c, name: name, id: next.span, parent: next.parent, began: time.Now(), ctx: ctx}
	if s != nil {
		if ends {
			name += ".begin"
		}
		s.write(ctx, c, name, attrs)
	}
	return ctx, span
}

func (c Category) Mark(ctx context.Context, name string, attrs ...slog.Attr) context.Context {
	if !c.On() {
		return ctx
	}
	ctx, _ = c.begin(ctx, name, attrs, false)
	return ctx
}

func (s *Span) On() bool { return s != nil }

func (s *Span) ID() string {
	if s == nil {
		return ""
	}
	return s.id
}

func (s *Span) End(attrs ...slog.Attr) {
	if s == nil {
		return
	}
	if w := current.Load(); w != nil {
		all := make([]slog.Attr, 0, len(attrs)+1)
		all = append(all, Dur(time.Since(s.began)))
		all = append(all, attrs...)
		w.write(s.ctx, s.cat, s.name+".end", all)
	}
}

func uitoa(n uint64) string {
	var b [20]byte
	i := len(b)
	for {
		i--
		b[i] = byte('0' + n%10)
		n /= 10
		if n == 0 {
			break
		}
	}
	return string(b[i:])
}

func Cell(name string) slog.Attr { return slog.String("cell", name) }

func Epoch(epoch uint64) slog.Attr { return slog.Uint64("epoch", epoch) }

func ReqID(id uint64) slog.Attr { return slog.Uint64("req_id", id) }

func CoreReq(id uint64) slog.Attr { return slog.Uint64("core_req", id) }

func Op(op uint64) slog.Attr { return slog.Uint64("op", op) }

func Stream(handle uint64) slog.Attr { return slog.Uint64("stream", handle) }

func Peer(node string) slog.Attr { return slog.String("peer", node) }

func Generation(generation uint64) slog.Attr { return slog.Uint64("generation", generation) }

func In(v any) slog.Attr { return slog.Any("in", v) }

func Out(v any) slog.Attr { return slog.Any("out", v) }

func Err(err error) slog.Attr { return slog.Any("err", err) }

func Dur(d time.Duration) slog.Attr { return slog.Duration("dur_ms", d) }

func Outcome(how string) slog.Attr { return slog.String("outcome", how) }

func Answer[T any](read outcome.Read[T], attrs ...slog.Attr) []slog.Attr {
	attrs = append(attrs, Outcome(outcome.Name(read)))
	if _, _, err := outcome.Get(read); err != nil {
		attrs = append(attrs, Err(err))
	}
	return attrs
}

type Secret interface{ TraceSecret() }

func processName(name string) string {
	return strings.Map(func(r rune) rune {
		if r < 0x20 || r == '"' || r == '\\' {
			return '_'
		}
		return r
	}, name)
}
