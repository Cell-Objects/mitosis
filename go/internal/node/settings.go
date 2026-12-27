package node

import (
	"cmp"
	"errors"
	"fmt"
	"math"
	"runtime"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/actor"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/arith"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
	"github.com/Cell-Objects/mitosis-go/go/internal/deploy"
	"github.com/Cell-Objects/mitosis-go/go/internal/engine/conn"
	"github.com/Cell-Objects/mitosis-go/go/internal/enginehost"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/leases/fleetloop"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/config"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/decisions"
	policyline "github.com/Cell-Objects/mitosis-go/go/internal/policy/line"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/pressure"
)

const (
	defaultReleases               = 128
	defaultCellRequests           = 64
	defaultReadyGateMs            = 120_000
	defaultLocalCacheMaxBytes     = 2 << 30
	defaultAlarmSummaryS          = 3600
	defaultDeployMaxAgeS          = 60
	defaultAdmissionWaitMs        = 1000
	maxAdmissionWaitMs            = 24 * 60 * 60 * 1000
	defaultQueueSwapGraceS        = 60
	maxQueueSwapGraceS            = 3600
	defaultQueueCannotStartDelayS = 30
	maxQueueCannotStartDelayS     = 86_400
	maxAlarmLookMs                = 24 * 60 * 60 * 1000
	maxAlarmDeathPauseS           = 3600
	defaultEngineDownMs           = 30_000
	defaultEngineOOMScoreAdd      = 500
	maxEngineOOMScoreAdd          = 1000
	maxUnfinishedMB               = 1 << 20
)

const engineDownVariable = "CELLOBJECTS_ENGINE_UNAVAILABLE_MS"

type settings struct {
	activations                           uint
	releases                              uint
	maxResident                           uint
	cellRequests                          uint64
	visitorConnections                    int
	unfinishedMB                          int64
	unreadMB                              int64
	uploads                               int
	maxRequests                           uint64
	placementWeight                       uint64
	rebalanceMs                           uint64
	readyGate                             time.Duration
	localCacheMax                         uint64
	alarmSummaryMs                        uint64
	recordingDir                          string
	recordingMaxBytes                     int64
	alarmDeathPauseMaxMs                  uint64
	deployMaxAgeMs                        uint64
	engineDown                            time.Duration
	engineOOMScoreAdd                     int
	admissionWait                         time.Duration
	queueSwapGrace, queueCannotStartDelay time.Duration
	drainTokenTTLMs                       uint64
	placeLeaseWait                        time.Duration
	alarms                                alarmPeriods
}

const (
	defaultRecordingMaxMB = 256
	maxRecordingMB        = 1 << 20
)

const defaultCPULimitMs = 30_000

func cpuLimitMs(getenv config.Source) (uint64, error) {
	r := &config.Reader{Source: getenv, Words: nodeWords}
	return r.Uint("CELLOBJECTS_CPU_LIMIT_MS", defaultCPULimitMs, 0, deploy.MaxCPULimitMS), r.Err()
}

func outboundPins(s settings, openFiles uint64) uint {
	ceiling := option.None[uint]()
	if s.maxResident != math.MaxUint {
		ceiling = option.Some(s.maxResident)
	}
	return pressure.OutboundPins(ceiling, openFiles)
}

func (s settings) visitors(ceiling option.Opt[uint64], openFiles uint64) pressure.Visitors {
	return pressure.Visitors{
		Connections:     cmp.Or(s.visitorConnections, pressure.VisitorConnections(ceiling, openFiles)),
		UnfinishedBytes: cmp.Or(s.unfinishedMB<<20, pressure.UnfinishedBytes(ceiling)),
		UnreadBytes:     cmp.Or(s.unreadMB<<20, pressure.UnreadBytes(ceiling)),
		Uploads:         cmp.Or(s.uploads, pressure.UploadPlaces(conn.DefaultLimits().LaneRequests(), s.maxRequests)),
	}
}

func (s settings) tcpPerObject() int { return int(max(min(s.cellRequests/2, math.MaxInt32), 1)) }

func readSettings(getenv config.Source, threads int) (settings, error) {
	r := &config.Reader{Source: getenv, Words: nodeWords}
	number := func(name string, fallback uint64) uint64 { return r.Uint(name, fallback, 0, math.MaxUint64) }
	positive := func(name string, fallback uint64) uint64 { return r.Uint(name, fallback, 1, math.MaxUint64) }
	s := settings{
		activations:        uint(positive("CELLOBJECTS_ACTIVATIONS", uint64(actor.DefaultMaxActivations(threads)))),
		releases:           uint(positive("CELLOBJECTS_RELEASES", defaultReleases)),
		maxResident:        uint(number("CELLOBJECTS_MAX_RESIDENT_CELLS", math.MaxUint)),
		cellRequests:       positive("CELLOBJECTS_MAX_CELL_REQUESTS", defaultCellRequests),
		visitorConnections: int(r.Uint("CELLOBJECTS_MAX_VISITOR_CONNECTIONS", 0, 16, math.MaxInt32)),
		unfinishedMB:       int64(r.Uint("CELLOBJECTS_MAX_UNFINISHED_MB", 0, 96, maxUnfinishedMB)),
		unreadMB:           int64(r.Uint("CELLOBJECTS_MAX_UNREAD_MB", 0, 96, maxUnfinishedMB)),
		uploads:            int(r.Uint("CELLOBJECTS_MAX_UPLOADS", 0, 1, uint64(conn.DefaultLimits().LaneRequests()))),
		maxRequests:        positive("CELLOBJECTS_MAX_REQUESTS", 0),
		placementWeight:    positive("CELLOBJECTS_PLACEMENT_WEIGHT", uint64(max(threads, 1))),
		rebalanceMs:        number("CELLOBJECTS_REBALANCE_INTERVAL_MS", fleetloop.DefaultRebalanceIntervalMs),
		readyGate:          time.Duration(number("CELLOBJECTS_READY_FLEET_GATE_MS", defaultReadyGateMs)) * time.Millisecond,
		localCacheMax:      number("CELLOBJECTS_LOCAL_CACHE_MAX_BYTES", defaultLocalCacheMaxBytes),
		alarmSummaryMs:     arith.SatMulU64(positive("CELLOBJECTS_ALARM_SUMMARY_S", defaultAlarmSummaryS), 1000),
		recordingMaxBytes:  int64(r.Uint("CELLOBJECTS_CORE_RECORDING_MAX_MB", defaultRecordingMaxMB, 1, maxRecordingMB)) << 20,
		deployMaxAgeMs:     arith.SatMulU64(number("CELLOBJECTS_DEPLOY_MAX_AGE_S", defaultDeployMaxAgeS), 1000),
		engineDown:         time.Duration(positive(engineDownVariable, defaultEngineDownMs)) * time.Millisecond,
		engineOOMScoreAdd:  int(r.Uint("CELLOBJECTS_ENGINE_OOM_SCORE_ADD", defaultEngineOOMScoreAdd, 0, maxEngineOOMScoreAdd)),
		admissionWait:      time.Duration(min(number("CELLOBJECTS_ADMISSION_WAIT_MS", defaultAdmissionWaitMs), maxAdmissionWaitMs)) * time.Millisecond,
		queueSwapGrace:     time.Duration(r.Uint("CELLOBJECTS_QUEUE_SWAP_GRACE_S", defaultQueueSwapGraceS, 0, maxQueueSwapGraceS)) * time.Second,
		queueCannotStartDelay: time.Duration(r.Uint("CELLOBJECTS_QUEUE_CANNOT_START_DELAY_S", defaultQueueCannotStartDelayS, 0,
			maxQueueCannotStartDelayS)) * time.Second,
		drainTokenTTLMs: testDrainTokenTTLMs(getenv),
		placeLeaseWait: time.Duration(min(positive("CELLOBJECTS_PLACE_LEASE_WAIT_MS", defaultPlaceLeaseWaitMs),
			math.MaxInt64/uint64(time.Millisecond))) * time.Millisecond,
		alarms: alarmPeriods{
			tidyMs:    positive("CELLOBJECTS_ALARM_TIDY_MS", 60_000),
			adoptMs:   positive("CELLOBJECTS_ALARM_ADOPT_MS", 0),
			rereadMs:  positive("CELLOBJECTS_ALARM_REREAD_MS", 600_000),
			lookMaxMs: r.Uint("CELLOBJECTS_ALARM_LOOK_MAX_MS", 0, 1, maxAlarmLookMs),
		},
	}
	s.recordingDir, _ = r.Text("CELLOBJECTS_CORE_RECORDING_DIR")
	s.alarmDeathPauseMaxMs = arith.SatMulU64(r.Uint("CELLOBJECTS_ALARM_DEATH_PAUSE_MAX_S", actor.DefaultAlarmDeathPauseMaxMs/1000, 1,
		maxAlarmDeathPauseS), 1000)
	refuseUnbuilt(r)
	return s, r.Err()
}

func availableParallelism() int { return max(runtime.GOMAXPROCS(0), 1) }

func nodeWords(bad *config.Error) error {
	if bad.Problem == config.Zero {
		return fmt.Errorf("%s must be greater than zero", bad.Name)
	}
	return fmt.Errorf("%s has invalid value %q", bad.Name, bad.Value)
}

func wakerTickMs(getenv config.Source) (uint64, error) {
	r := positiveReader(getenv, "a positive number")
	return r.Digits("CELLOBJECTS_WAKER_TICK_MS", defaultWakerTickMs, 1, math.MaxUint64), r.Err()
}

const defaultAlarmLookMaxMs = 3_600_000

func alarmLook(getenv config.Source, periods alarmPeriods) (tickMs, lookMaxMs uint64, err error) {
	if tickMs, err = wakerTickMs(getenv); err != nil {
		return 0, 0, err
	}
	if periods.lookMaxMs == 0 {
		return tickMs, max(defaultAlarmLookMaxMs, tickMs), nil
	}
	if periods.lookMaxMs < tickMs {
		return 0, 0, fmt.Errorf("CELLOBJECTS_ALARM_LOOK_MAX_MS (%d) must not be below CELLOBJECTS_WAKER_TICK_MS (%d): "+
			"the pause between two looks at an object that cannot start doubles from the tick up to it", periods.lookMaxMs, tickMs)
	}
	return tickMs, periods.lookMaxMs, nil
}

func positiveReader(getenv config.Source, want string) *config.Reader {
	return &config.Reader{Source: getenv, Words: func(bad *config.Error) error {
		return fmt.Errorf("%s must be %s, not %q", bad.Name, want, bad.Value)
	}}
}

const defaultDurability = decisions.DefaultDurability

func Durability(getenv config.Source) (fleet bool, err error) {
	durability, set := config.Raw(getenv, "CELLOBJECTS_DURABILITY")
	if !set {
		durability = defaultDurability
	}
	switch durability {
	case "fleet":
		return true, nil
	case "bucket":
		return false, nil
	}
	return false, errors.New("CELLOBJECTS_DURABILITY must be `bucket` or `fleet`")
}

func refuseUnbuilt(r *config.Reader) {
	if _, err := Durability(r.Source); err != nil {
		r.Refuse(err)
	}
	if otel, set := r.Raw("CELLOBJECTS_OTEL"); set && otel != "0" {
		r.Refuse(errors.New("CELLOBJECTS_OTEL: the Go node does not export telemetry yet; unset it or set it to 0"))
	}
}

func (s settings) deployMaxAge() time.Duration {
	return time.Duration(s.deployMaxAgeMs) * time.Millisecond
}

func persistentDir(getenv config.Source) bool {
	watch, _ := config.Raw(getenv, "CELLOBJECTS_WATCH")
	return watch != ""
}

func shardCPULimit(slots *appSlots, cpuLimitMs uint64, engine policyline.Engine) error {
	shard := ""
	for _, slot := range slots.engines {
		switch slot.class {
		case enginehost.Shard:
			shard = cmp.Or(shard, slot.name)
		case enginehost.Dedicated, enginehost.Quarantine:
		}
	}
	silentMs := uint64(engine.Silent.Milliseconds())
	switch {
	case shard == "":
		return nil
	case cpuLimitMs == 0:
		return fmt.Errorf("CELLOBJECTS_CPU_LIMIT_MS=0 (no limit) is refused on a node with shard engines (%s): "+
			"code that calculates without end on every worker would silence an engine other applications share, "+
			"and the node would kill it; set a limit below CELLOBJECTS_LINE_ENGINE_SILENT_S (%v)", shard, engine.Silent)
	case cpuLimitMs >= silentMs:
		return fmt.Errorf("CELLOBJECTS_CPU_LIMIT_MS (%d ms) must be below CELLOBJECTS_LINE_ENGINE_SILENT_S (%v) on a node "+
			"with shard engines (%s): else code that calculates on every worker silences an engine other applications "+
			"share, and the node kills it; lower the one or raise the other", cpuLimitMs, engine.Silent, shard)
	}
	return nil
}
