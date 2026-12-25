package leader

import (
	"fmt"
	"math"

	"github.com/Cell-Objects/mitosis-go/go/internal/logtier"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/config"
)

type Settings struct {
	HedgeMs     *uint64
	Window      uint64
	WindowBytes uint64
	Stream      bool
	Pipeline    int
}

func SettingsFrom(lookup config.Source) Settings {
	env := &config.Reader{Source: lookup}
	or := func(name string, fallback uint64) uint64 { return env.Uint(name, fallback, 0, math.MaxUint64) }
	settings := Settings{
		Window:      or("CELLOBJECTS_LOG_WINDOW", 0),
		WindowBytes: max(or("CELLOBJECTS_LOG_WINDOW_BYTES", 8<<20), 1),
		Pipeline:    4,
	}
	if _, set := env.Raw("CELLOBJECTS_LOG_HEDGE_MS"); set {
		if hedge, err := config.Uint(lookup, "CELLOBJECTS_LOG_HEDGE_MS", 0, 0, math.MaxUint64); err == nil {
			settings.HedgeMs = &hedge
		}
	}
	transport, _ := env.Raw("CELLOBJECTS_LOG_TRANSPORT")
	settings.Stream = transport == "stream"
	if settings.Window > 0 {
		settings.Pipeline = depthOf(settings.Window)
	} else if depth := or("CELLOBJECTS_LOG_PIPELINE", 0); depth > 0 {
		settings.Pipeline = depthOf(depth)
	}
	return settings
}

func depthOf(n uint64) int { return int(min(n, math.MaxInt)) }

func PolicyFrom(lookup config.Source) (logtier.EvictionPolicy, error) {
	policy := logtier.DefaultEvictionPolicy()
	env := &config.Reader{Source: lookup, Words: func(bad *config.Error) error {
		return fmt.Errorf("%s has invalid value %q: %w", bad.Name, bad.Value, bad.Err)
	}}
	override := func(name string, field *uint64) { *field = env.Uint(name, *field, 0, math.MaxUint64) }
	override("CELLOBJECTS_LOG_EVICT_BUDGET_MS", &policy.BudgetMs)
	override("CELLOBJECTS_LOG_EVICT_SUSTAIN_MS", &policy.SustainMs)
	override("CELLOBJECTS_LOG_EVICT_BACKSTOP_MS", &policy.BackstopMs)
	override("CELLOBJECTS_LOG_EVICT_QUARANTINE_MS", &policy.QuarantineMs)
	if err := env.Err(); err != nil {
		return logtier.EvictionPolicy{}, err
	}
	return policy, nil
}
