package node

import (
	"context"
	"log/slog"
	"slices"
)

func (p *appSlots) nameLogs() {
	for _, app := range p.ordered {
		app.log = p.log.With("app", app.id)
	}
	for _, engine := range p.engines {
		if app := engine.alone(); app != nil {
			engine.whose = append(engine.whose, slog.String("app", app.id))
		}
		engine.whose = append(engine.whose, slog.String("engine", engine.name))
		engine.log = slog.New(p.log.Handler().WithAttrs(engine.whose))
	}
}

func (p *appSlots) logOf(id string) *slog.Logger {
	if app := p.apps[id]; app != nil {
		return app.log
	}
	return p.log
}

func (s *engineSlot) alone() *appSlot {
	if len(s.members) != 1 {
		return nil
	}
	return s.members[0]
}

func (s *engineSlot) output(write func(line string, whose ...slog.Attr)) func(engine, line string) {
	if write == nil {
		return nil
	}
	return func(_, line string) { write(line, s.whose...) }
}

type ownerLog struct {
	slog.Handler
	slots *appSlots
	named bool
	root  slog.Handler
	bound []slog.Attr
}

func (h ownerLog) Handle(ctx context.Context, record slog.Record) error {
	record.Attrs(func(a slog.Attr) bool {
		h = h.namedBy(a)
		return !h.named
	})
	if !h.named && !slices.ContainsFunc(h.bound, func(a slog.Attr) bool { return a.Key == "engine" }) {
		h = h.of("")
	}
	return h.Handler.Handle(ctx, record)
}

func (h ownerLog) of(app string) ownerLog {
	h.named = true
	h.Handler = h.root.WithAttrs(append([]slog.Attr{slog.String("app", app)}, h.bound...))
	return h
}

func (h ownerLog) WithAttrs(attrs []slog.Attr) slog.Handler {
	h.Handler, h.bound = h.Handler.WithAttrs(attrs), append(slices.Clip(h.bound), attrs...)
	for _, a := range attrs {
		h = h.namedBy(a)
	}
	return h
}

func (h ownerLog) WithGroup(name string) slog.Handler {
	h.Handler = h.Handler.WithGroup(name)
	h.root, h.bound = h.Handler, nil
	return h
}

func (h ownerLog) namedBy(a slog.Attr) ownerLog {
	if h.named {
		return h
	}
	switch a.Key {
	case "app":
		h.named = true
	case "cell", "room", "root", "scope":
		if app, err := h.slots.forCell(a.Value.String()); err == nil {
			return h.of(app.id)
		}
	}
	return h
}
