package enginehost

import (
	"cmp"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/engine/wire"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/config"
	policyline "github.com/Cell-Objects/mitosis-go/go/internal/policy/line"
	"github.com/Cell-Objects/mitosis-go/go/internal/trace"
)

func Environment(environ []string) []string {
	out := make([]string, 0, 16)
	for _, kv := range environ {
		name, _, ok := strings.Cut(kv, "=")
		if ok && engineReads(name) {
			out = append(out, kv)
		}
	}
	return out
}

func engineReads(name string) bool {
	row, ok := config.Lookup(name)
	return ok && row.Engine && (row.Origin != config.TestHook || passTestHooks)
}

var passTestHooks bool

var BeforeInit = []string{trace.EnvTrace, trace.EnvFile, trace.EnvMaxMB, trace.EnvProcess}

func Settings(lookup config.Source) map[string]string {
	settings := map[string]string{}
	for _, row := range config.Settings {
		if !row.Engine || row.Origin != config.Celld && row.Origin != config.GoOnly || row.Kind == config.KindPrefix ||
			slices.Contains(BeforeInit, row.Name) {
			continue
		}
		if value, set := lookup(row.Name); set {
			settings[row.Name] = value
		}
	}
	return settings
}

func settingsOf(settings map[string]string) []*wire.Setting {
	list := make([]*wire.Setting, 0, len(settings))
	for _, name := range slices.Sorted(maps.Keys(settings)) {
		list = append(list, &wire.Setting{Name: name, Value: settings[name]})
	}
	return list
}

func InitSettings(spec Spec) []*wire.Setting {
	settings := maps.Clone(spec.Settings)
	if settings == nil {
		settings = map[string]string{}
	}
	rules := policyline.Defaults()
	for name, value := range map[string]time.Duration{
		"CELLOBJECTS_ALARM_RUN_S":               cmp.Or(max(spec.AlarmRun, 0), rules.Waits.AlarmRun),
		"CELLOBJECTS_LINE_WORKER_NOT_READING_S": cmp.Or(max(spec.WorkerNotReading, 0), rules.Worker.NotReading),
	} {
		settings[name] = strconv.FormatInt(int64(value/time.Second), 10)
	}
	return settingsOf(settings)
}
