package replicator

import (
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/core/arith"
	"github.com/Cell-Objects/mitosis-go/go/internal/history/contents"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/config"
	"github.com/Cell-Objects/mitosis-go/go/internal/services/queue"
)

const (
	captureWorkers = 8
)

type CompactionConfig struct {
	MinTXIDs uint64
	Workers  int
}

type Config struct {
	Watch        string
	Prefix       string
	TimestampKey string

	Flush                   time.Duration
	GroupCommit             time.Duration
	Idle                    time.Duration
	DurabilityTimeoutMs     uint64
	SyncSlots, RestoreSlots int

	Compaction *CompactionConfig `optional:"old saves are not merged (a setting)"`
	Limits     contents.Limits
	KeepMs     uint64

	TruncatePages         uint32
	PagedRestore          bool
	PagedMinBytes         uint64
	HydrateBytesPerSecond uint64
}

func DefaultConfig(watch, prefix string) Config {
	config, err := ConfigFrom(watch, prefix, func(string) (string, bool) { return "", false })
	if err != nil {
		panic(err)
	}
	return config
}

func ConfigFrom(watch, prefix string, lookup config.Source) (Config, error) {
	env := &config.Reader{Source: lookup, Words: settingWords}
	lenient := &config.Reader{Source: lookup}
	settings := Config{
		Watch:        watch,
		Prefix:       prefix,
		Flush:        time.Duration(env.Uint("CELLOBJECTS_LOG_FLUSH_MS", 2000, 0, math.MaxInt32)) * time.Millisecond,
		GroupCommit:  time.Millisecond,
		Idle:         25 * time.Millisecond,
		Limits:       contents.Usual,
		KeepMs:       7 * 24 * 3600 * 1000,
		SyncSlots:    64,
		RestoreSlots: 64,

		PagedRestore:          lenient.Flag("CELLOBJECTS_LTX_PAGED", true),
		PagedMinBytes:         arith.SatMulU64(lenient.Uint("CELLOBJECTS_LTX_PAGED_MIN_MB", 256, 0, math.MaxUint64), 1<<20),
		HydrateBytesPerSecond: arith.SatMulU64(lenient.Uint("CELLOBJECTS_LTX_HYDRATE_MBPS", 16, 0, math.MaxUint64), 1<<20),
		TruncatePages:         uint32(lenient.Uint("CELLOBJECTS_LTX_TRUNCATE_PAGES", 128, 0, math.MaxUint32)),
	}
	timeout := env.Uint("CELLOBJECTS_LTX_DURABILITY_TIMEOUT_SECS", 10, 0, math.MaxUint64)
	if env.Err() == nil && timeout == 0 {
		return Config{}, fmt.Errorf("CELLOBJECTS_LTX_DURABILITY_TIMEOUT_SECS must be greater than zero, not 0")
	}
	settings.DurabilityTimeoutMs = arith.SatMulU64(timeout, 1000)
	if env.Flag("CELLOBJECTS_LTX_COMPACTION", true) {
		settings.Compaction = compactionFrom(env)
	}
	return settings, env.Err()
}

func compactionFrom(env *config.Reader) *CompactionConfig {
	minTXIDs := env.Uint("CELLOBJECTS_LTX_COMPACTION_MIN_TXIDS", 256, 0, math.MaxInt32)
	workers := env.Uint("CELLOBJECTS_LTX_COMPACTIONS", 2, 0, math.MaxInt)
	switch {
	case minTXIDs < 2:
		env.Refuse(fmt.Errorf("CELLOBJECTS_LTX_COMPACTION_MIN_TXIDS must be at least 2"))
	case workers == 0:
		env.Refuse(fmt.Errorf("CELLOBJECTS_LTX_COMPACTIONS must be positive"))
	}
	return &CompactionConfig{MinTXIDs: minTXIDs, Workers: int(workers)}
}

func settingWords(bad *config.Error) error {
	want := fmt.Sprintf("a number up to %d", bad.Max)
	if bad.Kind == config.KindFlag {
		want = "0 or 1"
	}
	return fmt.Errorf("%s has invalid value %q: want %s", bad.Name, bad.Value, want)
}

func isQueue(cell string) bool {
	class, _, found := strings.Cut(cell, ":")
	return found && class == queue.ReservedClass
}

func (c *Config) truncatePages(cell string) uint32 {
	if isQueue(cell) {
		return 0
	}
	return c.TruncatePages
}
