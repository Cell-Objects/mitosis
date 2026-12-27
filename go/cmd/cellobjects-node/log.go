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
	"github.com/Cell-Objects/mitosis-go/go/internal/egress/fetch"
	"github.com/Cell-Objects/mitosis-go/go/internal/engine/wire"
	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
	"github.com/Cell-Objects/mitosis-go/go/internal/node"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/shown"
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

func (h recordHandler) console(line node.ConsoleLine) {
	prefix := ""
	switch line.Level {
	case wire.ConsoleLevel_CONSOLE_LEVEL_WARN:
		prefix = "WARN "
	case wire.ConsoleLevel_CONSOLE_LEVEL_ERROR:
		prefix = "ERROR "
	case wire.ConsoleLevel_CONSOLE_LEVEL_UNSPECIFIED, wire.ConsoleLevel_CONSOLE_LEVEL_DEBUG,
		wire.ConsoleLevel_CONSOLE_LEVEL_INFO:
	}
	to := h.Of(line.Whose...)
	var fields []slog.Attr
	if line.Script != "" {
		fields = append(fields, slog.String("script", line.Script))
	}
	if line.LoadedWorker != "" {
		fields = append(fields, slog.String("loaded_worker", line.LoadedWorker))
	}
	if line.AtMS > 0 {
		to.ConsoleAt(time.UnixMilli(line.AtMS), prefix, line.Text, fields...)
		return
	}
	to.Console(prefix, line.Text, fields...)
}

func (h recordHandler) writeLine(line string, whose ...slog.Attr) { h.Of(whose...).WriteLine(line) }

func logEgress(log *slog.Logger, policy dial.Policy, allow string, proxies fetch.ProxyEnv) {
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
	log.Info("a Worker reaches public addresses, and of this machine and private networks only what " + dial.AllowVar +
		" names, each host as the application writes it, such as localhost:5432; port 25 is closed too")
	if proxies.Usable() {
		log.Warn("a proxy is set (HTTP_PROXY, HTTPS_PROXY or ALL_PROXY), but a Worker's fetch() does not use it: the node connects " +
			"itself, to check each address. If this server reaches the internet through the proxy alone, set " + dial.ModeVar + "=open")
	}
	for _, warning := range dial.Warnings(policy) {
		log.Warn(warning)
	}
}

func bootFailure(out io.Writer, err error) {
	_, _ = fmt.Fprintf(out, "%s ERROR cellobjects: %s\n", fleetclock.Now().UTC().Format("2006-01-02T15:04:05.000000Z"), shown.Line(shown.Addresses(err.Error())))
}
