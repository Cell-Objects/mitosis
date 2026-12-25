package trace

import (
	"context"
	"log/slog"
	"strconv"
	"sync"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/alarm/fleetclock"
)

const timeLayout = "2006-01-02T15:04:05.000000000Z"

var buffers = sync.Pool{New: func() any { b := make([]byte, 0, 1024); return &b }}

var head = [...]string{"cell", "epoch", "req_id", "core_req", "op", "stream", "peer", "generation", "dur_ms", "outcome", "err"}

func (s *sink) write(ctx context.Context, c Category, ev string, attrs []slog.Attr) {
	bp := s.build(ctx, c, ev, attrs)
	if s.queue != nil {
		s.queue.put(bp)
		return
	}
	s.mu.Lock()
	_, _ = s.w.Write(*bp)
	s.mu.Unlock()
	if cap(*bp) <= 64<<10 {
		buffers.Put(bp)
	}
}

func buffer() *[]byte {
	if bp, ok := buffers.Get().(*[]byte); ok {
		return bp
	}
	return new([]byte)
}

func (s *sink) build(ctx context.Context, c Category, ev string, attrs []slog.Attr) *[]byte {
	since := time.Since(s.started)
	bp := buffer()
	e := &encoder{b: (*bp)[:0]}
	e.b = append(e.b, `{"t":"`...)
	e.b = fleetclock.Now().UTC().AppendFormat(e.b, timeLayout)
	e.b = append(e.b, `","mono_ns":`...)
	e.b = strconv.AppendInt(e.b, int64(since), 10)
	e.b = append(e.b, `,"proc":`...)
	e.string(*s.process.Load())
	e.b = append(e.b, `,"cat":"`...)
	e.b = append(e.b, c.String()...)
	e.b = append(e.b, `","ev":`...)
	e.string(ev)

	var fields []slog.Attr
	if carried := carriedOf(ctx); carried != nil {
		if carried.span != "" {
			e.b = append(e.b, `,"span":`...)
			e.string(carried.span)
		}
		if carried.parent != "" {
			e.b = append(e.b, `,"parent":`...)
			e.string(carried.parent)
		}
		fields = carried.fields
	}
	for _, key := range head {
		a, ok := find(attrs, key)
		if !ok {
			a, ok = find(fields, key)
		}
		if ok {
			e.attr(a)
		}
	}
	for _, a := range attrs {
		if a.Key == "in" || a.Key == "out" || isHead(a.Key) || a.Key == "msg" && !c.Asked() {
			continue
		}
		e.attr(a)
	}
	if c.Asked() {
		for _, key := range [...]string{"in", "out"} {
			if a, ok := find(attrs, key); ok {
				e.attr(a)
			}
		}
	}
	e.b = append(e.b, "}\n"...)
	*bp = e.b
	return bp
}

func isHead(key string) bool {
	for _, k := range head {
		if k == key {
			return true
		}
	}
	return false
}

func find(attrs []slog.Attr, key string) (slog.Attr, bool) {
	for i := len(attrs) - 1; i >= 0; i-- {
		if attrs[i].Key == key {
			return attrs[i], true
		}
	}
	return slog.Attr{}, false
}

func (e *encoder) attr(a slog.Attr) {
	v := a.Value.Resolve()
	switch v.Kind() {
	case slog.KindAny:
		if v.Any() == nil {
			return
		}
		if err, ok := v.Any().(error); ok && err == nil {
			return
		}
	case slog.KindString:
		if v.String() == "" {
			return
		}
	case slog.KindUint64:
		if v.Uint64() == 0 && correlated(a.Key) {
			return
		}
	case slog.KindInt64:
		if v.Int64() == 0 && correlated(a.Key) {
			return
		}
	case slog.KindGroup:
		for _, inner := range v.Group() {
			inner.Key = a.Key + "." + inner.Key
			e.attr(inner)
		}
		return
	}
	e.b = append(e.b, ',')
	e.string(a.Key)
	e.b = append(e.b, ':')
	if secretName(a.Key) {
		e.redacted(v.Kind() == slog.KindString, len(v.String()))
		return
	}
	switch v.Kind() {
	case slog.KindString:
		e.text(v.String())
	case slog.KindInt64:
		e.b = strconv.AppendInt(e.b, v.Int64(), 10)
	case slog.KindUint64:
		e.b = strconv.AppendUint(e.b, v.Uint64(), 10)
	case slog.KindFloat64:
		e.float(v.Float64())
	case slog.KindBool:
		e.b = strconv.AppendBool(e.b, v.Bool())
	case slog.KindDuration:
		e.ms(v.Duration())
	case slog.KindTime:
		e.string(v.Time().UTC().Format(time.RFC3339Nano))
	default:
		e.value(v.Any(), 0, true, a.Key == "vars")
	}
}
