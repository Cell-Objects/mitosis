package main

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/alarm/fleetclock"
	"github.com/Cell-Objects/mitosis-go/go/internal/cli/common"
	"github.com/Cell-Objects/mitosis-go/go/internal/egress/dial"
	"github.com/Cell-Objects/mitosis-go/go/internal/engine/wire"
	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
)

type recordHandler struct{ *logline.Handler }

type fleetTime struct{ slog.Handler }

func (h fleetTime) Handle(ctx context.Context, record slog.Record) error {
	record.Time = fleetclock.Now()
	return h.Handler.Handle(ctx, record)
}

func (h fleetTime) WithAttrs(attrs []slog.Attr) slog.Handler {
	return fleetTime{h.Handler.WithAttrs(attrs)}
}
func (h fleetTime) WithGroup(name string) slog.Handler { return fleetTime{h.Handler.WithGroup(name)} }

func newRecordHandler(out io.Writer, filter *logline.Filter) recordHandler {
	return recordHandler{logline.New(out, filter)}
}

func logFilter(env *common.Env) *logline.Filter {
	return logline.FromEnv(env.Raw("RUST_LOG"))
}

func (h recordHandler) console(level wire.ConsoleLevel, text string, emittedAtMS int64) {
	prefix := ""
	switch level {
	case wire.ConsoleLevel_CONSOLE_LEVEL_WARN:
		prefix = "WARN "
	case wire.ConsoleLevel_CONSOLE_LEVEL_ERROR:
		prefix = "ERROR "
	case wire.ConsoleLevel_CONSOLE_LEVEL_UNSPECIFIED, wire.ConsoleLevel_CONSOLE_LEVEL_DEBUG,
		wire.ConsoleLevel_CONSOLE_LEVEL_INFO:
	}
	if emittedAtMS > 0 {
		h.ConsoleAt(time.UnixMilli(emittedAtMS), prefix, text)
		return
	}
	h.Console(prefix, text)
}

func (h recordHandler) writeLine(line string) { h.WriteLine(line) }

func logEgress(log *slog.Logger, policy dial.Policy, allow string) {
	log = log.With(logline.Target("cellobjects::tenant_egress"))
	message, list, public := dial.Describe(policy)
	if !public {
		log.Info(message)
		if strings.TrimSpace(allow) != "" {
			log.Warn(dial.OpenWithAllow)
		}
		return
	}
	log.Info(message, "allow", logline.Display(list))
	for _, warning := range dial.Warnings(policy) {
		log.Warn(warning)
	}
}

func bootFailure(out io.Writer, err error) {
	_, _ = fmt.Fprintf(out, "%s ERROR cellobjects: %s\n", fleetclock.Now().UTC().Format("2006-01-02T15:04:05.000000Z"), strings.ReplaceAll(err.Error(), "\n", " "))
}
