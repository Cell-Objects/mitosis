package queue

import (
	"strconv"

	"github.com/Cell-Objects/mitosis-go/go/internal/core/arith"
)

const ReservedClass = "__Queue"

const (
	MaxMessageBytes               = 128_000
	MaxSendBatchBytes             = 256_000
	MaxBatchMessages              = 100
	MaxBatchTimeoutSeconds uint16 = 60
	MaxRetries             uint16 = 100
	MaxConcurrency         uint16 = 250
	MaxDelaySeconds        uint32 = 86_400
)

const (
	DefaultMaxBatchSize           uint16 = 10
	DefaultMaxBatchTimeoutSeconds uint16 = 5
	DefaultMaxRetries             uint16 = 3
)

const RetentionMs int64 = 4 * 24 * 60 * 60 * 1000

func CellName(queueName string) string { return queueName }

func Rearm(now int64, batchDeadline, earliestVisible, earliestLeaseExpiry, nextSweep *int64) (at int64, ok bool) {
	for _, deadline := range [...]*int64{batchDeadline, earliestVisible, earliestLeaseExpiry, nextSweep} {
		if deadline == nil {
			continue
		}
		if !ok || *deadline < at {
			at = *deadline
		}
		ok = true
	}
	if !ok {
		return 0, false
	}
	return max(at, now), true
}

func RetryAt(now int64, explicitSeconds, configuredSeconds *uint32) int64 {
	var seconds uint32
	switch {
	case explicitSeconds != nil:
		seconds = *explicitSeconds
	case configuredSeconds != nil:
		seconds = *configuredSeconds
	}
	return arith.SatAddI64(now, arith.SatMulI64(int64(seconds), 1000))
}

func Exhausted(attempt, maxRetries uint16) bool {
	return attempt > maxRetries
}

type ExpiredLeaseAction uint8

const (
	LeaseRetryAt ExpiredLeaseAction = iota
	LeaseExhausted
	LeaseDeletePurged
)

type ExpiredLease struct {
	Attempt   uint16
	Action    ExpiredLeaseAction
	RetryAtMs int64
}

func ExpireLease(now int64, priorFailures, maxRetries uint16, configuredDelaySeconds *uint32, purgeOnSettle bool) ExpiredLease {
	attempt := arith.SatAddU16(priorFailures, 1)
	switch {
	case purgeOnSettle:
		return ExpiredLease{Attempt: attempt, Action: LeaseDeletePurged}
	case Exhausted(attempt, maxRetries):
		return ExpiredLease{Attempt: attempt, Action: LeaseExhausted}
	default:
		return ExpiredLease{
			Attempt:   attempt,
			Action:    LeaseRetryAt,
			RetryAtMs: RetryAt(now, nil, configuredDelaySeconds),
		}
	}
}

func LeaseDurationMs(admissionWaitMs, handlerBudgetMs, settleBudgetMs int64) int64 {
	return arith.SatAddI64(arith.SatAddI64(admissionWaitMs, handlerBudgetMs), settleBudgetMs)
}

type BatchRow struct {
	Seq             int64
	VisibleAt       int64
	LeaseGeneration uint64
	LeasedUntil     *int64
	PurgeOnSettle   bool
}

type PlannedLease struct {
	Seq        int64
	Generation uint64
	Reclaimed  bool
}

type LeaseMember struct {
	Seq        int64
	MessageID  string
	Generation uint64
}

func SettlementMatches(current, submitted []LeaseMember) bool {
	if len(current) == 0 || len(current) != len(submitted) {
		return false
	}
	for index, member := range current {
		for _, prior := range current[:index] {
			if prior.MessageID == member.MessageID {
				return false
			}
		}
	}

	matched := make([]bool, len(current))
	for _, claim := range submitted {
		found := false
		for index, member := range current {
			if !matched[index] && member == claim {
				matched[index] = true
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	return true
}

func CanInstallLease(activeBatches uint, maxConcurrency uint16) bool {
	return activeBatches < uint(maxConcurrency)
}

type PurgeRow struct {
	Seq            int64
	LeaseIDPresent bool
	LeasedUntil    *int64
}

type PurgePlan struct {
	Delete        []int64
	MarkForSettle []int64
}

func PlanPurge(now int64, rows []PurgeRow) PurgePlan {
	var plan PurgePlan
	for _, row := range rows {
		if row.LeaseIDPresent && leaseLive(row.LeasedUntil, now) {
			plan.MarkForSettle = append(plan.MarkForSettle, row.Seq)
		} else {
			plan.Delete = append(plan.Delete, row.Seq)
		}
	}
	return plan
}

func leaseLive(leasedUntil *int64, now int64) bool {
	return leasedUntil != nil && *leasedUntil > now
}

type BatchPlan struct {
	Leases       []PlannedLease
	DeletePurged []int64
}

type PlanError struct {
	Seq int64
}

func (e PlanError) Error() string {
	return "queue message " + strconv.FormatInt(e.Seq, 10) + " exhausted its lease generation"
}

func PlanBatch(now int64, rows []BatchRow, maxBatchSize uint) (BatchPlan, error) {
	var plan BatchPlan
	for _, row := range rows {
		liveLease := leaseLive(row.LeasedUntil, now)
		if row.PurgeOnSettle {
			if !liveLease {
				plan.DeletePurged = append(plan.DeletePurged, row.Seq)
			}
			continue
		}
		if uint(len(plan.Leases)) >= maxBatchSize || row.VisibleAt > now || liveLease {
			continue
		}
		generation, ok := arith.CheckedAddU64(row.LeaseGeneration, 1)
		if !ok {
			return BatchPlan{}, PlanError{Seq: row.Seq}
		}
		plan.Leases = append(plan.Leases, PlannedLease{
			Seq:        row.Seq,
			Generation: generation,
			Reclaimed:  row.LeasedUntil != nil,
		})
	}
	return plan, nil
}

type QueueConfig struct {
	MaxBatchSize           uint16
	MaxBatchTimeoutSeconds uint16
	MaxRetries             uint16
	MaxConcurrency         *uint16
	DeliveryDelaySeconds   uint32
	RetryDelaySeconds      *uint32
}

type ConfigError struct {
	Field   string
	Message string
}

func (e ConfigError) Error() string { return e.Field + " " + e.Message }

func ValidateConfig(config QueueConfig) error {
	if config.MaxBatchSize < 1 || config.MaxBatchSize > MaxBatchMessages {
		return ConfigError{"max_batch_size", "must be between 1 and 100"}
	}
	if config.MaxBatchTimeoutSeconds > MaxBatchTimeoutSeconds {
		return ConfigError{"max_batch_timeout", "must be between 0 and 60 seconds"}
	}
	if config.MaxRetries > MaxRetries {
		return ConfigError{"max_retries", "must be between 0 and 100"}
	}
	if value := config.MaxConcurrency; value != nil && (*value < 1 || *value > MaxConcurrency) {
		return ConfigError{"max_concurrency", "must be between 1 and 250"}
	}
	if config.DeliveryDelaySeconds > MaxDelaySeconds {
		return ConfigError{"delivery_delay", "must be between 0 and 86400 seconds"}
	}
	if value := config.RetryDelaySeconds; value != nil && *value > MaxDelaySeconds {
		return ConfigError{"retry_delay", "must be between 0 and 86400 seconds"}
	}
	return nil
}
