package leader

import (
	"context"
	"log/slog"

	"github.com/Cell-Objects/mitosis-go/go/internal/trace"
)

func (m *Manager) decided(ctx context.Context, ev, reason string, attrs ...slog.Attr) {
	if !trace.NodeLog.On() {
		return
	}
	trace.NodeLog.Event(ctx, ev, append(attrs, slog.String("session", m.Session), slog.String("reason", reason))...)
}
