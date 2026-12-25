package logline

import (
	"errors"
	"log/slog"
	"math"
	"slices"
	"strconv"
	"strings"
)

type Filter struct {
	directives []directive
	lowest     slog.Level
	fields     bool
}

type directive struct {
	target    string
	hasTarget bool
	fields    []string
	level     slog.Level
}

const off = slog.Level(math.MaxInt)

func FromEnv(value string, set bool) *Filter {
	if set {
		if filter, err := Parse(value); err == nil {
			return filter
		}
	}
	filter, _ := Parse("info")
	return filter
}

func Parse(spec string) (*Filter, error) {
	filter := &Filter{lowest: off}
	for _, part := range strings.Split(spec, ",") {
		if part == "" {
			continue
		}
		d, static, err := parseDirective(strings.TrimSpace(part))
		if err != nil {
			return nil, err
		}
		if !static {
			continue
		}
		filter.add(d)
	}
	return filter, nil
}

func (f *Filter) add(d directive) {
	for i, have := range f.directives {
		if have.hasTarget == d.hasTarget && have.target == d.target && slices.Equal(have.fields, d.fields) {
			f.directives[i] = d
			f.recount()
			return
		}
	}
	f.directives = append(f.directives, d)
	slices.SortStableFunc(f.directives, func(a, b directive) int {
		if la, lb := targetLength(a), targetLength(b); la != lb {
			return lb - la
		}
		return len(b.fields) - len(a.fields)
	})
	f.recount()
}

func targetLength(d directive) int {
	if !d.hasTarget {
		return -1
	}
	return len(d.target)
}

func (f *Filter) recount() {
	f.lowest, f.fields = off, false
	for _, d := range f.directives {
		f.lowest = min(f.lowest, d.level)
		f.fields = f.fields || len(d.fields) > 0
	}
}

func (f *Filter) Enabled(target string, level slog.Level) bool { return f.enabled(target, level, nil) }

func (f *Filter) mayEnable(level slog.Level) bool { return f.lowest != off && level >= f.lowest }

func (f *Filter) enabled(target string, level slog.Level, keys []string) bool {
	for _, d := range f.directives {
		if d.hasTarget && !strings.HasPrefix(target, d.target) {
			continue
		}
		if !containsAll(keys, d.fields) {
			continue
		}
		return d.level != off && level >= d.level
	}
	return false
}

func containsAll(keys, names []string) bool {
	for _, name := range names {
		if !slices.Contains(keys, name) {
			return false
		}
	}
	return true
}

var errDirective = errors.New("invalid filter directive")

func parseDirective(text string) (d directive, static bool, err error) {
	d.level = levelTrace
	rest := text
	if rest == "" {
		return d, true, nil
	}
	first := rest[0]
	if first != '[' && !isTargetStart(rune(first)) {
		return d, false, errDirective
	}
	end := strings.IndexAny(rest, "=[")
	if end < 0 {
		if level, ok := parseLevel(rest); ok {
			d.level = level
		} else {
			d.target, d.hasTarget = rest, true
		}
		return d, true, nil
	}
	if end > 0 {
		d.target, d.hasTarget = rest[:end], true
	}
	rest = rest[end:]
	static = true
	if strings.HasPrefix(rest, "[") {
		closing := strings.IndexByte(rest, ']')
		if closing < 0 {
			return d, false, errDirective
		}
		span := rest[1:closing]
		rest = rest[closing+1:]
		name, fields, hasFields := strings.Cut(span, "{")
		if name != "" {
			static = false
		}
		if hasFields {
			list, ok := strings.CutSuffix(fields, "}")
			if !ok {
				return d, false, errDirective
			}
			for _, field := range strings.Split(list, ",") {
				if field == "" {
					return d, false, errDirective
				}
				if _, _, valued := strings.Cut(field, "="); valued {
					static = false
				}
				d.fields = append(d.fields, field)
			}
		}
		if rest == "" {
			return d, static, nil
		}
	}
	level, ok := strings.CutPrefix(rest, "=")
	if !ok {
		return d, false, errDirective
	}
	if level != "" {
		if d.level, ok = parseLevel(level); !ok {
			return d, false, errDirective
		}
	}
	return d, static, nil
}

func isTargetStart(r rune) bool {
	return r == '-' || r == ':' || r == '_' || r >= '0' && r <= '9' || r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r > 0x7f
}

const levelTrace = slog.Level(math.MinInt)

func parseLevel(text string) (slog.Level, bool) {
	if n, err := strconv.ParseUint(text, 10, 64); err == nil {
		if n > 5 {
			return 0, false
		}
		return [...]slog.Level{off, slog.LevelError, slog.LevelWarn, slog.LevelInfo, slog.LevelDebug, levelTrace}[n], true
	}
	switch strings.ToLower(text) {
	case "off":
		return off, true
	case "error":
		return slog.LevelError, true
	case "warn":
		return slog.LevelWarn, true
	case "info":
		return slog.LevelInfo, true
	case "debug":
		return slog.LevelDebug, true
	case "trace":
		return levelTrace, true
	}
	return 0, false
}
