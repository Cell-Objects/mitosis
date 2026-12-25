package actor

import (
	"encoding/hex"
	"fmt"
	"io"
	"io/fs"
	"math"
	"strconv"
	"strings"

	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/arith"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/config"
	policyoutcome "github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/pressure"
)

const (
	defaultTTLMs                  uint64 = 10_000
	defaultHandlerBudgetS         uint64 = 300
	defaultAlarmResidentMs        int64  = 3_600_000
	defaultMaxOutboundWebsockets  uint64 = 32
	defaultLogRecoveryBackoffMs   uint64 = 1_000
	defaultLogRecoveryAttempts    uint64 = 240
	maxEvictions                  uint   = 4
	activationsPerThread                 = 8
	minActivations, maxActivation        = 16, 128
)

func DefaultMaxActivations(threads int) int {
	return min(max(threads*activationsPerThread, minActivations), maxActivation)
}

type Limits struct {
	MaxResident    uint
	MaxActivations uint
	MaxReleases    uint
	OutboundPins   uint
}

type Settings struct {
	Config              core.Config
	OperationDeadlineMs uint64
	HandlerBudgetMs     uint64
	LeaseTTLMs          uint64
}

func SettingsFromEnv(getenv config.Source, limits Limits, peerProtocol uint16, totalMemory option.Opt[uint64], sticky bool) (Settings, error) {
	env := &config.Reader{Source: getenv, Words: settingWords}
	positive := func(name string, fallback uint64) uint64 { return env.Uint(name, fallback, 1, math.MaxUint64) }
	deadline := positive("CELLOBJECTS_OPERATION_DEADLINE_MS", DefaultOperationDeadlineMs)
	settings := Settings{
		OperationDeadlineMs: deadline,
		HandlerBudgetMs:     arith.SatMulU64(positive("CELLOBJECTS_HANDLER_BUDGET_S", defaultHandlerBudgetS), 1_000),
		LeaseTTLMs:          positive("CELLOBJECTS_TTL_MS", defaultTTLMs),
		Config: core.Config{
			MaxResident:               limits.MaxResident,
			MaxActivations:            limits.MaxActivations,
			MaxEvictions:              maxEvictions,
			MaxReleases:               limits.MaxReleases,
			MaxOutboundWebsockets:     uint(positive("CELLOBJECTS_MAX_OUTBOUND_WEBSOCKETS", defaultMaxOutboundWebsockets)),
			RequireNodeLease:          true,
			PeerProtocol:              peerProtocol,
			OperationDeadlineMs:       option.Some(deadline),
			OwnerLogRecoveryBackoffMs: positive("CELLOBJECTS_RECOVERY_RETRY_MS", defaultLogRecoveryBackoffMs),
			OwnerLogRecoveryAttempts:  uint32(env.Uint("CELLOBJECTS_RECOVERY_RETRIES", defaultLogRecoveryAttempts, 1, math.MaxUint32)),
			AlarmResidentMs:           uint64(max(env.Int("CELLOBJECTS_ALARM_RESIDENT_MS", defaultAlarmResidentMs), 0)),
		},
	}
	if limits.OutboundPins > 0 {
		settings.Config.MaxOutboundPins = option.Some(limits.OutboundPins)
	}
	if seconds := positive("CELLOBJECTS_IDLE_EVICT_S", 0); seconds > 0 {
		settings.Config.IdleEvictMs = option.Some(arith.SatMulU64(seconds, 1_000))
	}
	maxRSS := option.None[uint64]()
	if _, set := env.Raw("CELLOBJECTS_MAX_RSS_MB"); set {
		maxRSS = option.Some(env.Uint("CELLOBJECTS_MAX_RSS_MB", 0, 0, math.MaxUint64))
	}
	settings.Config.Pressure = pressure.PressureConfigFromLimits(totalMemory, maxRSS)
	settings.Config.OwnershipOnEvict = ownershipOnEvict(env)
	if sticky {
		settings.Config.OwnershipOnEvict = core.OwnershipOnEvictSticky
	}
	return settings, env.Err()
}

func settingWords(bad *config.Error) error {
	if bad.Problem == config.Zero {
		return fmt.Errorf("%s must be greater than zero, not %s", bad.Name, bad.Value)
	}
	return fmt.Errorf("%s has invalid value %q", bad.Name, bad.Value)
}

func ownershipOnEvict(env *config.Reader) core.OwnershipOnEvict {
	raw, set := env.Raw("CELLOBJECTS_PRESSURE_OWNERSHIP")
	switch strings.TrimSpace(raw) {
	case "sticky":
		return core.OwnershipOnEvictSticky
	case "release":
		return core.OwnershipOnEvictRelease
	}
	if set {
		env.Refuse(fmt.Errorf("CELLOBJECTS_PRESSURE_OWNERSHIP must be `release` or `sticky`, not `%s`", strings.TrimSpace(raw)))
	}
	return core.OwnershipOnEvictRelease
}

func MachineMemory(root fs.FS) option.Opt[uint64] {
	for _, path := range []string{"sys/fs/cgroup/memory.max", "sys/fs/cgroup/memory/memory.limit_in_bytes"} {
		limit, found, err := policyoutcome.Get(cgroupLimit(root, path))
		if err != nil {
			continue
		}
		if found && limit.IsSome() {
			return limit
		}
	}
	raw, found, err := policyoutcome.Get(policyoutcome.File(fs.ReadFile(root, "proc/meminfo")))
	if err != nil {
		return option.None[uint64]()
	}
	if !found {
		return option.None[uint64]()
	}
	for line := range strings.Lines(string(raw)) {
		rest, found := strings.CutPrefix(line, "MemTotal:")
		if !found {
			continue
		}
		if fields := strings.Fields(rest); len(fields) > 0 {
			if kb, err := strconv.ParseUint(fields[0], 10, 64); err == nil {
				return option.Some(arith.SatMulU64(kb, 1024))
			}
		}
		break
	}
	return option.None[uint64]()
}

func cgroupLimit(root fs.FS, path string) policyoutcome.Read[option.Opt[uint64]] {
	raw, found, err := policyoutcome.Get(policyoutcome.File(fs.ReadFile(root, path)))
	if err != nil {
		return policyoutcome.Failed[option.Opt[uint64]]{Err: err}
	}
	if !found {
		return policyoutcome.Absent[option.Opt[uint64]]{}
	}
	text := strings.TrimSpace(string(raw))
	var limit option.Opt[uint64]
	if text != "max" {
		n, err := strconv.ParseUint(text, 10, 64)
		if err != nil {
			return policyoutcome.Failed[option.Opt[uint64]]{Err: err}
		}
		if n < 1<<50 {
			limit = option.Some(n)
		}
	}
	return policyoutcome.Found[option.Opt[uint64]]{Value: limit}
}

func NewProcessGeneration(random io.Reader) (string, error) {
	bytes := make([]byte, 32)
	if _, err := io.ReadFull(random, bytes); err != nil {
		return "", err
	}
	return hex.EncodeToString(bytes), nil
}

func NewNodeSessionID(random io.Reader) (string, error) {
	bytes := make([]byte, 16)
	if _, err := io.ReadFull(random, bytes); err != nil {
		return "", err
	}
	return "node_" + hex.EncodeToString(bytes), nil
}
