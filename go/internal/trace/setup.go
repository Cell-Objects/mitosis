package trace

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/alarm/fleetclock"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/config"
)

const (
	EnvTrace   = "CELLOBJECTS_TRACE"
	EnvFile    = "CELLOBJECTS_TRACE_FILE"
	EnvProcess = "CELLOBJECTS_TRACE_PROCESS"
	EnvMaxMB   = "CELLOBJECTS_TRACE_MAX_MB"
)

const DefaultMaxMB = 256

const defaultOn = true

type Config struct {
	Mask     uint64
	File     string
	Process  string
	MaxBytes int64
	Asked    uint64
	Unknown  []string
}

func FromEnv(src config.Source) Config {
	cfg := Config{File: config.String(src, EnvFile), Process: config.String(src, EnvProcess), MaxBytes: DefaultMaxMB << 20}
	if mb, err := strconv.ParseUint(strings.TrimSpace(config.String(src, EnvMaxMB)), 10, 32); err == nil && mb > 0 {
		cfg.MaxBytes = int64(mb) << 20
	}
	value := strings.ToLower(strings.TrimSpace(config.String(src, EnvTrace)))
	if value == "" && defaultOn || value == "steps" || value == "on" {
		cfg.Mask = 1<<numCategories - 1
		return cfg
	}
	for _, name := range strings.Split(value, ",") {
		switch name = strings.TrimSpace(name); name {
		case "", "0", "off", "false", "no":
		case "1", "all", "true", "yes":
			cfg.Mask = 1<<numCategories - 1
		default:
			if c, ok := CategoryNamed(name); ok {
				cfg.Mask |= 1 << c
			} else {
				cfg.Unknown = append(cfg.Unknown, name)
			}
		}
	}
	cfg.Asked = cfg.Mask
	return cfg
}

func CategoryNamed(name string) (Category, bool) {
	for i, n := range categoryNames {
		if n == name {
			return Category(i), true
		}
	}
	return 0, false
}

func names(m uint64) string {
	var list []string
	for c := Category(0); c < numCategories; c++ {
		if m&(1<<c) != 0 {
			list = append(list, c.String())
		}
	}
	return strings.Join(list, ",")
}

type sink struct {
	mu         sync.Mutex
	w          io.Writer
	queue      *queue
	file       io.WriteCloser
	path       string
	explicit   bool
	maxBytes   int64
	process    atomic.Pointer[string]
	spanPrefix string
	started    time.Time
}

var current atomic.Pointer[sink]

func Start(cfg Config, defaultFile, process string) (path string, stop func()) {
	if cfg.Mask == 0 {
		return "", func() {}
	}
	if cfg.Process != "" {
		process = cfg.Process
	}
	path = cfg.File
	if path == "" {
		path = defaultFile
	}
	if path == "" {
		return "", func() {}
	}
	if cfg.MaxBytes <= 0 {
		cfg.MaxBytes = DefaultMaxMB << 20
	}
	file := newRotating(path, cfg.MaxBytes)
	s := newSink(nil, process)
	s.file, s.path, s.explicit, s.maxBytes = file, path, cfg.File != "", cfg.MaxBytes
	s.queue = newQueue(s, file)
	current.Store(s)
	mask.Store(cfg.Mask)
	asked.Store(cfg.Asked & cfg.Mask)
	Node.Event(context.Background(), "trace.start", slog.String("categories", names(cfg.Mask)),
		slog.Any("unknown", cfg.Unknown), slog.String("file", path), slog.Int64("max_mb", cfg.MaxBytes>>20),
		slog.Int("pid", os.Getpid()))
	return path, func() {
		if current.CompareAndSwap(s, nil) {
			mask.Store(0)
			asked.Store(0)
		}
		s.queue.close()
	}
}

func newSink(w io.Writer, process string) *sink {
	s := &sink{w: w, started: time.Now(),
		spanPrefix: fmt.Sprintf("%04x", uint16(fleetclock.Now().UnixNano()^int64(os.Getpid())<<7))}
	process = processName(process)
	s.process.Store(&process)
	return s
}

func Enable(w io.Writer, process string, cats ...Category) (restore func()) {
	var m uint64
	for _, c := range cats {
		m |= 1 << c
	}
	if len(cats) == 0 {
		m = 1<<numCategories - 1
	}
	s := newSink(w, process)
	current.Store(s)
	mask.Store(m)
	asked.Store(m)
	return func() {
		if current.CompareAndSwap(s, nil) {
			mask.Store(0)
			asked.Store(0)
		}
	}
}

func SetProcess(process string) {
	if s := current.Load(); s != nil {
		process = processName(process)
		s.process.Store(&process)
	}
}

func ChildEnv(env []string, slot string, run uint64) []string {
	m := mask.Load()
	s := current.Load()
	out := make([]string, 0, len(env)+4)
	for _, kv := range env {
		name, _, _ := strings.Cut(kv, "=")
		if name == EnvTrace || name == EnvFile || name == EnvProcess || name == EnvMaxMB {
			continue
		}
		out = append(out, kv)
	}
	if m == 0 || s == nil || s.path == "" {
		return append(out, EnvTrace+"=0")
	}
	if a := asked.Load(); a != 0 {
		out = append(out, EnvTrace+"="+names(a))
	}
	node := strings.ReplaceAll(strings.TrimPrefix(*s.process.Load(), "node:"), "/", "_")
	id := node + "/" + slot + "/" + uitoa(run)
	file := filepath.Join(filepath.Dir(s.path), "engine-"+strings.ReplaceAll(slot, "/", "_")+"-"+uitoa(run)+".trace")
	if s.explicit {
		file = s.path + ".engine-" + strings.ReplaceAll(id, "/", "-")
	}
	return append(out, EnvProcess+"=engine:"+id, EnvFile+"="+file,
		EnvMaxMB+"="+strconv.FormatInt(max(s.maxBytes>>20, 1), 10))
}

func Forward(line string) bool {
	if !strings.HasPrefix(line, `{"t":"`) {
		return false
	}
	s := current.Load()
	if s == nil {
		return false
	}
	bp := buffer()
	*bp = append(append((*bp)[:0], line...), '\n')
	if s.queue != nil {
		s.queue.put(bp)
		return true
	}
	s.mu.Lock()
	_, _ = s.w.Write(*bp)
	s.mu.Unlock()
	return true
}

func Logger(c Category) *slog.Logger { return slog.New(&handler{cat: c}) }

type handler struct {
	cat   Category
	attrs []slog.Attr
	group string
}

func (h *handler) Enabled(context.Context, slog.Level) bool { return h.cat.On() }

func (h *handler) Handle(ctx context.Context, r slog.Record) error {
	if !h.cat.On() {
		return nil
	}
	s := current.Load()
	if s == nil {
		return nil
	}
	attrs := append([]slog.Attr(nil), h.attrs...)
	r.Attrs(func(a slog.Attr) bool {
		if h.group != "" {
			a.Key = h.group + "." + a.Key
		}
		attrs = append(attrs, a)
		return true
	})
	if r.Level >= slog.LevelWarn {
		attrs = append(attrs, slog.String("level", r.Level.String()))
	}
	s.write(ctx, h.cat, r.Message, attrs)
	return nil
}

func (h *handler) WithAttrs(attrs []slog.Attr) slog.Handler {
	next := *h
	next.attrs = append(append([]slog.Attr(nil), h.attrs...), attrs...)
	if h.group != "" {
		for i := len(h.attrs); i < len(next.attrs); i++ {
			next.attrs[i].Key = h.group + "." + next.attrs[i].Key
		}
	}
	return &next
}

func (h *handler) WithGroup(name string) slog.Handler {
	next := *h
	if next.group != "" {
		name = next.group + "." + name
	}
	next.group = name
	return &next
}
