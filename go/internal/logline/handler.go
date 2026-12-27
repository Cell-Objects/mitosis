package logline

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/Cell-Objects/mitosis-go/go/internal/alarm/fleetclock"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/shown"
)

const timeLayout = "2006-01-02T15:04:05.000000Z"

type Display string

func (d Display) String() string { return string(d) }

type target string

func Target(name string) slog.Attr { return slog.Any("target", target(name)) }

type Handler struct {
	out    io.Writer
	mu     *sync.Mutex
	filter *Filter
	target string
	event  string
	fields []string
	keys   []string
	cause  string
}

func New(out io.Writer, filter *Filter) *Handler {
	return &Handler{out: out, mu: &sync.Mutex{}, filter: filter}
}

func (h *Handler) Enabled(_ context.Context, level slog.Level) bool { return h.filter.mayEnable(level) }

func (h *Handler) Handle(_ context.Context, record slog.Record) error {
	event, fixed := h.event, h.target
	var fields []string
	keys := h.keys
	cause, ownCause := h.cause, slices.Contains(h.keys, "cause")
	record.Attrs(func(a slog.Attr) bool {
		if t, ok := a.Value.Any().(target); ok && a.Value.Kind() == slog.KindAny {
			fixed = string(t)
			return true
		}
		if a.Key == "event" {
			event = a.Value.Resolve().String()
		}
		if a.Key == "cause" {
			ownCause = true
		}
		if chain := causeOf(a); chain != "" && cause == "" {
			cause = chain
		}
		fields = appendAttr(fields, "", a)
		if h.filter.fields {
			keys = append(keys, a.Key)
		}
		return true
	})
	if cause != "" && !ownCause {
		fields = append(fields, "cause="+onOneLine(cause))
	}
	name := fixed
	if name == "" {
		name = targetOf(event, record.PC)
	}
	if !h.filter.enabled(name, record.Level, keys) {
		return nil
	}
	when := record.Time
	if when.IsZero() {
		when = fleetclock.Now()
	}
	var line strings.Builder
	line.WriteString(when.UTC().Format(timeLayout))
	line.WriteByte(' ')
	line.WriteString(levelText(record.Level))
	line.WriteByte(' ')
	line.WriteString(name)
	line.WriteString(": ")
	written := record.Message != ""
	writeMessage(&line, record.Message)
	for _, list := range [][]string{h.fields, fields} {
		for _, field := range list {
			if written {
				line.WriteByte(' ')
			}
			line.WriteString(field)
			written = true
		}
	}
	line.WriteByte('\n')
	return h.write(line.String())
}

func (h *Handler) WithAttrs(attrs []slog.Attr) slog.Handler { return h.Of(attrs...) }

func (h *Handler) Of(attrs ...slog.Attr) *Handler {
	next := *h
	next.fields = append([]string(nil), h.fields...)
	next.keys = append([]string(nil), h.keys...)
	for _, a := range attrs {
		if t, ok := a.Value.Any().(target); ok && a.Value.Kind() == slog.KindAny {
			next.target = string(t)
			continue
		}
		if a.Key == "event" {
			next.event = a.Value.Resolve().String()
		}
		if chain := causeOf(a); chain != "" && next.cause == "" {
			next.cause = chain
		}
		next.fields = appendAttr(next.fields, "", a)
		next.keys = append(next.keys, a.Key)
	}
	return &next
}

func causeOf(a slog.Attr) string {
	if a.Value.Kind() != slog.KindAny {
		return ""
	}
	e, ok := a.Value.Any().(errorValue)
	if !ok {
		return ""
	}
	if chain := Chain(e.err); chain != Outermost(e.err) {
		return chain
	}
	return ""
}

func (h *Handler) WithGroup(string) slog.Handler { return h }

func (h *Handler) whose() string {
	if len(h.fields) == 0 {
		return ""
	}
	return strings.Join(h.fields, " ") + " "
}

func (h *Handler) Console(prefix, text string, fields ...slog.Attr) {
	h.ConsoleAt(fleetclock.Now(), prefix, text, fields...)
}

func (h *Handler) ConsoleAt(emitted time.Time, prefix, text string, fields ...slog.Attr) {
	if !h.filter.enabled(ConsoleTarget, slog.LevelInfo, nil) {
		return
	}
	if len(fields)+len(h.fields) > 0 {
		text = oneLine.Replace(text)
	} else {
		text = continued.Replace(text)
	}
	var line strings.Builder
	line.WriteString(emitted.UTC().Format(timeLayout))
	line.WriteString("  INFO " + ConsoleTarget + ": ")
	writeMessage(&line, h.whose()+prefix+text)
	for _, field := range fields {
		for _, written := range appendAttr(nil, "", field) {
			line.WriteString(" " + written)
		}
	}
	line.WriteByte('\n')
	_ = h.write(line.String())
}

var oneLine = strings.NewReplacer("\n", `\n`, "\r", `\r`, "\u2028", `\u{2028}`, "\u2029", `\u{2029}`)

var continued = strings.NewReplacer("\r\n", "\n\t", "\n", "\n\t", "\r", `\r`)

const ConsoleTarget = "cell_console"

func (h *Handler) WriteLine(line string) {
	head, rest, record := strings.Cut(shown.Addresses(line), ": ")
	switch whose := h.whose(); {
	case whose != "" && record && !strings.Contains(head, "="):
		line = head + ": " + whose + rest
	case record:
		line = whose + head + ": " + rest
	default:
		line = whose + head
	}
	_ = h.write(line + "\n")
}

func (h *Handler) write(text string) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	_, err := io.WriteString(h.out, text)
	return err
}

func levelText(level slog.Level) string {
	switch {
	case level < slog.LevelDebug:
		return "TRACE"
	case level < slog.LevelInfo:
		return "DEBUG"
	case level < slog.LevelWarn:
		return " INFO"
	case level < slog.LevelError:
		return " WARN"
	}
	return "ERROR"
}

func appendAttr(fields []string, prefix string, a slog.Attr) []string {
	a.Value = a.Value.Resolve()
	if a.Equal(slog.Attr{}) {
		return fields
	}
	if a.Value.Kind() == slog.KindGroup {
		if a.Key != "" {
			prefix += a.Key + "."
		}
		for _, inner := range a.Value.Group() {
			fields = appendAttr(fields, prefix, inner)
		}
		return fields
	}
	var value strings.Builder
	writeValue(&value, a.Value)
	return append(fields, prefix+a.Key+"="+onOneLine(value.String()))
}

func onOneLine(value string) string {
	value = shown.Addresses(value)
	if strings.IndexFunc(value, shown.Commands) < 0 {
		return value
	}
	var out strings.Builder
	for _, r := range value {
		if shown.Commands(r) {
			escape(&out, r)
		} else {
			out.WriteRune(r)
		}
	}
	return out.String()
}

func writeValue(out *strings.Builder, value slog.Value) {
	switch value.Kind() {
	case slog.KindString:
		quote(out, value.String())
	case slog.KindAny:
		switch v := value.Any().(type) {
		case errorValue:
			out.WriteString(Outermost(v.err))
		case error:
			out.WriteString(v.Error())
		case fmt.Stringer:
			out.WriteString(v.String())
		case []byte:
			quote(out, string(v))
		default:
			fmt.Fprintf(out, "%+v", v)
		}
	default:
		out.WriteString(value.String())
	}
}

func quote(out *strings.Builder, s string) {
	out.WriteByte('"')
	for _, r := range s {
		switch {
		case r == '\\' || r == '"':
			out.WriteByte('\\')
			out.WriteRune(r)
		case unicode.IsPrint(r):
			out.WriteRune(r)
		default:
			escape(out, r)
		}
	}
	out.WriteByte('"')
}

func escape(out *strings.Builder, r rune) {
	switch r {
	case '\t':
		out.WriteString(`\t`)
	case '\r':
		out.WriteString(`\r`)
	case '\n':
		out.WriteString(`\n`)
	case 0:
		out.WriteString(`\0`)
	default:
		out.WriteString(`\u{` + strconv.FormatInt(int64(r), 16) + `}`)
	}
}

func writeMessage(out *strings.Builder, text string) {
	for len(text) > 0 {
		r, size := utf8.DecodeRuneInString(text)
		switch {
		case r == 0x1b || r == 0x07 || r == 0x08 || r == 0x0c || r == 0x7f:
			fmt.Fprintf(out, `\x%02x`, r)
		case r >= 0x80 && r <= 0x9f:
			out.WriteString(`\u{` + strconv.FormatInt(int64(r), 16) + `}`)
		default:
			out.WriteString(text[:size])
		}
		text = text[size:]
	}
}
