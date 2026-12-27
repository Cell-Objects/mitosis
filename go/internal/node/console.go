package node

import (
	"log/slog"

	"github.com/Cell-Objects/mitosis-go/go/internal/engine/wire"
)

type ConsoleLine struct {
	Level        wire.ConsoleLevel
	Text         string
	AtMS         int64
	Whose        []slog.Attr
	Script       string
	LoadedWorker string
}

func (n *Node) consoleLine(engine *engineSlot, record *wire.ConsoleRecord) ConsoleLine {
	line := ConsoleLine{Level: record.GetLevel(), Text: record.GetText(), AtMS: record.GetAtMs(), LoadedWorker: record.GetLoadedWorker()}
	app := engine.appOf(record.GetScript())
	switch {
	case app == nil:
		line.Whose = engine.whose
	case n.slots.dedicated():
		line.Whose = []slog.Attr{slog.String("app", app.id)}
	default:
		if g := app.current.Load(); g != nil && len(g.scripts) > 1 {
			line.Script = app.scriptName(record.GetScript())
		}
	}
	return line
}

func (s *engineSlot) appOf(script string) *appSlot {
	for _, app := range s.members {
		if app.hostname == "" || app.id == script {
			return app
		}
	}
	return nil
}

func (p *appSlots) scriptName(cell, id string) string {
	if app, err := p.forCell(cell); err == nil {
		return app.scriptName(id)
	}
	return id
}

func (s *appSlot) scriptName(id string) string {
	if g := s.current.Load(); g != nil && g.scripts[id] != nil {
		return g.scripts[id].name
	}
	return id
}
