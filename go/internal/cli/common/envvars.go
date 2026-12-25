package common

import (
	"errors"
	"fmt"
	"math"
	"net/url"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/Cell-Objects/mitosis-go/go/internal/policy/config"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/peer"
)

const (
	celldPrefix = "CELLD_"
	ownPrefix   = "CELLOBJECTS_"
)

func (e *Env) AdoptCelldNames() error {
	if e.Environ == nil || e.Setenv == nil || e.Unsetenv == nil {
		return nil
	}
	var adopted []string
	for _, entry := range e.Environ() {
		name, value, _ := strings.Cut(entry, "=")
		rest, old := strings.CutPrefix(name, celldPrefix)
		if !old || !utf8.ValidString(name) {
			continue
		}
		renamed := ownPrefix + rest
		current, set := e.environment(renamed)
		if set && current != value {
			return fmt.Errorf("%s and %s are both set, to different values; remove one", name, renamed)
		}
		if !set {
			if err := e.Setenv(renamed, value); err != nil {
				return fmt.Errorf("set %s: %w", renamed, err)
			}
			adopted = append(adopted, name)
		}
		if err := e.Unsetenv(name); err != nil {
			return fmt.Errorf("unset %s: %w", name, err)
		}
	}
	if len(adopted) > 0 {
		e.Note("cellobjects: reading %s as %s*", strings.Join(adopted, ", "), ownPrefix)
	}
	return nil
}

func (e *Env) ValidateEnvironment() error {
	if err := e.AdoptCelldNames(); err != nil {
		return err
	}
	var environ []string
	if e.Environ != nil {
		environ = e.Environ()
	}
	if err := config.StartCheck(e.lookup, environ); err != nil {
		return err
	}
	if _, err := config.Uint(e.lookup, "CELLOBJECTS_PRESENCE_HEARTBEAT_MS", 50, 50, 30_000); err != nil {
		return err
	}
	if value, set, err := outcome.Get(e.Positive("CELLOBJECTS_V8_HEAP_LIMIT_MB")); err != nil {
		return err
	} else if set && value > math.MaxUint64/(1024*1024) {
		return fmt.Errorf("CELLOBJECTS_V8_HEAP_LIMIT_MB is too large: %d", value)
	}
	if _, err := config.Enum(e.lookup, "CELLOBJECTS_LOG_TRANSPORT", "", "http", "stream"); err != nil {
		return err
	}
	if _, err := config.Enum(e.lookup, "CELLOBJECTS_PRESSURE_OWNERSHIP", "", "release", "sticky"); err != nil {
		return err
	}
	if node, set, err := outcome.Get(e.Value("CELLOBJECTS_NODE")); err != nil {
		return err
	} else if set && !peer.ValidIdentity(node) {
		return errors.New("CELLOBJECTS_NODE must be a safe node name of 1 to 128 ASCII letters, numbers, dots, dashes, or underscores")
	}
	return e.validateTelemetry()
}

func (e *Env) validateTelemetry() error {
	if value, set, err := outcome.Get(e.Value("CELLOBJECTS_OTEL")); err != nil {
		return err
	} else if set && value != "0" && value != "1" {
		endpoint, err := url.Parse(value)
		if err != nil || endpoint.Scheme != "http" && endpoint.Scheme != "https" ||
			endpoint.Host == "" || strings.ContainsAny(value, "?#") {
			return fmt.Errorf("CELLOBJECTS_OTEL must be 0, 1, or an HTTP(S) collector base URL, not %s", DebugString(value))
		}
	}
	headers, _, err := outcome.Get(e.Value("OTEL_EXPORTER_OTLP_HEADERS"))
	if err != nil {
		return err
	}
	for pair := range strings.SplitSeq(headers, ",") {
		if strings.TrimSpace(pair) != "" && !strings.Contains(pair, "=") {
			return fmt.Errorf("OTEL_EXPORTER_OTLP_HEADERS: %s", DebugString(pair))
		}
	}
	if _, _, err := outcome.Get(e.Positive("OTEL_EXPORTER_OTLP_TIMEOUT")); err != nil {
		return err
	}
	if _, _, err := outcome.Get(e.Value("OTEL_SERVICE_NAME")); err != nil {
		return err
	}
	if err := e.validateSampler(); err != nil {
		return err
	}
	if value, set, err := outcome.Get(e.Value("CELLOBJECTS_OTEL_RETENTION")); err != nil {
		return err
	} else if set && value != "none" {
		digits, ok := strings.CutSuffix(value, "d")
		days, problem := parseUint(digits, math.MaxUint32)
		if !ok || problem != "" || days == 0 {
			return fmt.Errorf("CELLOBJECTS_OTEL_RETENTION must be <n>d or none: %s", DebugString(value))
		}
	}
	for _, name := range []string{"CELLOBJECTS_OTEL_FLUSH_MS", "CELLOBJECTS_OTEL_FLUSH_BYTES"} {
		if _, _, err := outcome.Get(e.Positive(name)); err != nil {
			return err
		}
	}
	_, _, err = outcome.Get(e.Value("CELLOBJECTS_OTEL_BUCKET"))
	return err
}

func (e *Env) validateSampler() error {
	sampler, set, err := outcome.Get(e.Value("OTEL_TRACES_SAMPLER"))
	if err != nil || !set {
		return err
	}
	switch sampler {
	case "parentbased_always_on", "always_on", "parentbased_always_off", "always_off":
		return nil
	case "traceidratio", "parentbased_traceidratio":
	default:
		return fmt.Errorf("unsupported OTEL_TRACES_SAMPLER %s", DebugString(sampler))
	}
	arg, set, err := outcome.Get(e.Value("OTEL_TRACES_SAMPLER_ARG"))
	if err != nil {
		return err
	}
	if !set {
		return errors.New("OTEL_TRACES_SAMPLER_ARG is required")
	}
	ratio, err := strconv.ParseFloat(arg, 64)
	if err != nil && !errors.Is(err, strconv.ErrRange) || strings.ContainsAny(arg, "_xX") {
		return fmt.Errorf("OTEL_TRACES_SAMPLER_ARG: %s", DebugString(arg))
	}
	if !(ratio >= 0 && ratio <= 1) {
		return fmt.Errorf("OTEL_TRACES_SAMPLER_ARG must be in [0, 1]: %s", arg)
	}
	return nil
}

func (e *Env) Value(name string) outcome.Read[string] {
	return config.Text(e.lookup, name)
}

func (e *Env) Raw(name string) (value string, set bool) { return config.Raw(e.lookup, name) }

func (e *Env) Setting(name string) string { return config.String(e.lookup, name) }

func (e *Env) Flag(name string, fallback bool) (bool, error) {
	return config.Flag(e.lookup, name, fallback)
}

func (e *Env) Uint(name string) outcome.Read[uint64] { return e.number(name, 0) }

func (e *Env) Positive(name string) outcome.Read[uint64] { return e.number(name, 1) }

func (e *Env) number(name string, min uint64) outcome.Read[uint64] {
	return config.ReadUint(e.lookup, name, min, math.MaxUint64)
}
