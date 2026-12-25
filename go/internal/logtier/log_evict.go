package logtier

import (
	"slices"

	"github.com/Cell-Objects/mitosis-go/go/internal/core/arith"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/coretypes"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/ordered"
)

type EvictionPolicy struct {
	BudgetMs          uint64
	SiblingFactor     uint64
	SustainMs         uint64
	BackstopMs        uint64
	QuarantineMs      uint64
	MinSwapIntervalMs uint64
	WindowMs          uint64
	MinSamples        uint
	HedgeFloorMs      uint64
	HedgeFactor       uint64
}

func DefaultEvictionPolicy() EvictionPolicy {
	return EvictionPolicy{
		BudgetMs:          25,
		SiblingFactor:     4,
		SustainMs:         2_000,
		BackstopMs:        1_500,
		QuarantineMs:      300_000,
		MinSwapIntervalMs: 10_000,
		WindowMs:          3_000,
		MinSamples:        5,
		HedgeFloorMs:      250,
		HedgeFactor:       4,
	}
}

type Verdict uint8

const (
	VerdictHealthy Verdict = iota
	VerdictSuspect
	VerdictEvict
)

func (v Verdict) String() string {
	switch v {
	case VerdictHealthy:
		return "Healthy"
	case VerdictSuspect:
		return "Suspect"
	case VerdictEvict:
		return "Evict"
	}
	return coretypes.UnknownVariant("Verdict", uint8(v))
}

const (
	VerdictRuleNone     = ""
	VerdictRuleBackstop = "backstop"
	VerdictRuleSustain  = "sustain"
)

type VerdictDetail struct {
	Rule             string
	OutstandingMs    uint64
	OwnMedianMs      uint64
	HasOwnMedian     bool
	Samples          uint
	SiblingMedianMs  uint64
	HasSiblingMedian bool
	ThresholdMs      uint64
	SuspectMs        uint64
}

type AppendSample struct {
	CompletedAtMs uint64
	LatencyMs     uint64
}

type memberHealth struct {
	samples          []AppendSample
	outstandingSince *uint64
	suspectSince     *uint64
}

func (h *memberHealth) clone() *memberHealth {
	return &memberHealth{
		samples:          slices.Clone(h.samples),
		outstandingSince: h.outstandingSince,
		suspectSince:     h.suspectSince,
	}
}

func (h *memberHealth) prune(nowMs, windowMs uint64) {
	for len(h.samples) > 0 {
		if arith.SatAddU64(h.samples[0].CompletedAtMs, windowMs) < nowMs {
			h.samples = h.samples[1:]
		} else {
			break
		}
	}
	if len(h.samples) == 0 {
		h.samples = nil
	}
}

func (h *memberHealth) medianMs() (uint64, bool) {
	if len(h.samples) == 0 {
		return 0, false
	}
	sorted := make([]uint64, len(h.samples))
	for i, sample := range h.samples {
		sorted[i] = sample.LatencyMs
	}
	slices.Sort(sorted)
	return sorted[len(sorted)/2], true
}

type FollowerHealth struct {
	members          ordered.OrderedMap[coretypes.NodeId, *memberHealth]
	quarantinedUntil ordered.OrderedMap[coretypes.NodeId, uint64]
	lastSwapMs       *uint64
}

func (h *FollowerHealth) Clone() FollowerHealth {
	return FollowerHealth{
		members:          h.members.Clone((*memberHealth).clone),
		quarantinedUntil: h.quarantinedUntil.Clone(nil),
		lastSwapMs:       h.lastSwapMs,
	}
}

func (h *FollowerHealth) member(member string) *memberHealth {
	if health, ok := h.members.Get(member); ok {
		return health
	}
	health := &memberHealth{
		samples:          nil,
		outstandingSince: nil,
		suspectSince:     nil,
	}
	h.members.Set(member, health)
	return health
}

func (h *FollowerHealth) Reset() {
	h.members = ordered.OrderedMap[coretypes.NodeId, *memberHealth]{}
}

func (h *FollowerHealth) AppendSamplesForTest(member string) []AppendSample {
	health, ok := h.members.Get(member)
	if !ok {
		return nil
	}
	return slices.Clone(health.samples)
}

func (h *FollowerHealth) AppendStarted(member string, nowMs uint64) {
	health := h.member(member)
	if health.outstandingSince == nil {
		health.outstandingSince = new(nowMs)
	}
}

func (h *FollowerHealth) AppendCompleted(member string, nowMs, latencyMs uint64) {
	health := h.member(member)
	health.outstandingSince = nil
	health.samples = append(health.samples, AppendSample{CompletedAtMs: nowMs, LatencyMs: latencyMs})
}

func (h *FollowerHealth) Verdict(policy *EvictionPolicy, member string, siblings []coretypes.NodeId, nowMs uint64) Verdict {
	verdict, _ := h.VerdictDetailed(policy, member, siblings, nowMs)
	return verdict
}

func (h *FollowerHealth) VerdictDetailed(policy *EvictionPolicy, member string, siblings []coretypes.NodeId, nowMs uint64) (Verdict, VerdictDetail) {
	var detail VerdictDetail
	var siblingMedian uint64
	hasSiblingMedian := false
	for _, sibling := range siblings {
		if sibling == member {
			continue
		}
		health, ok := h.members.Get(sibling)
		if !ok {
			continue
		}
		health.prune(nowMs, policy.WindowMs)
		median, ok := health.medianMs()
		if !ok {
			continue
		}
		if !hasSiblingMedian || median < siblingMedian {
			siblingMedian, hasSiblingMedian = median, true
		}
	}
	detail.SiblingMedianMs, detail.HasSiblingMedian = siblingMedian, hasSiblingMedian
	health, ok := h.members.Get(member)
	if !ok {
		return VerdictHealthy, detail
	}
	if health.outstandingSince != nil {
		detail.OutstandingMs = arith.SatSubU64(nowMs, *health.outstandingSince)
		if detail.OutstandingMs >= policy.BackstopMs {
			detail.Rule = VerdictRuleBackstop
			return VerdictEvict, detail
		}
	}
	health.prune(nowMs, policy.WindowMs)
	detail.Samples = uint(len(health.samples))
	ownMedian, ok := health.medianMs()
	if !ok {
		return VerdictHealthy, detail
	}
	detail.OwnMedianMs, detail.HasOwnMedian = ownMedian, true
	if detail.Samples < policy.MinSamples {
		health.suspectSince = nil
		return VerdictHealthy, detail
	}
	if !hasSiblingMedian && slices.ContainsFunc(siblings, func(s coretypes.NodeId) bool { return s != member }) {
		health.suspectSince = nil
		return VerdictHealthy, detail
	}
	var scaled uint64
	if hasSiblingMedian {
		scaled = arith.SatMulU64(siblingMedian, policy.SiblingFactor)
	}
	threshold := max(scaled, policy.BudgetMs)
	detail.ThresholdMs = threshold
	if ownMedian <= threshold {
		health.suspectSince = nil
		return VerdictHealthy, detail
	}
	if health.suspectSince == nil {
		health.suspectSince = new(nowMs)
	}
	since := *health.suspectSince
	detail.SuspectMs = arith.SatSubU64(nowMs, since)
	if detail.SuspectMs >= policy.SustainMs {
		detail.Rule = VerdictRuleSustain
		return VerdictEvict, detail
	}
	return VerdictSuspect, detail
}

func (h *FollowerHealth) Evicted(policy *EvictionPolicy, member string, nowMs uint64) {
	_ = policy
	h.members.Delete(member)
	h.lastSwapMs = new(nowMs)
}

func (h *FollowerHealth) AppendIncapable(policy *EvictionPolicy, member string, nowMs uint64) {
	h.quarantinedUntil.Set(member, arith.SatAddU64(nowMs, policy.QuarantineMs))
	h.members.Delete(member)
}

func (h *FollowerHealth) SwapAllowed(policy *EvictionPolicy, nowMs uint64) bool {
	return h.lastSwapMs == nil || arith.SatSubU64(nowMs, *h.lastSwapMs) >= policy.MinSwapIntervalMs
}

func (h *FollowerHealth) HedgeDeadlineMs(policy *EvictionPolicy, nowMs uint64) uint64 {
	var worst uint64
	for _, health := range h.members.Range() {
		health.prune(nowMs, policy.WindowMs)
		for _, sample := range health.samples {
			worst = max(worst, sample.LatencyMs)
		}
	}
	limit := arith.SatMulU64(policy.BackstopMs/3, 2)
	floor := min(policy.HedgeFloorMs, limit)
	return min(max(arith.SatMulU64(policy.HedgeFactor, worst), floor), limit)
}

func (h *FollowerHealth) Quarantined(candidate string, nowMs uint64) bool {
	until, ok := h.quarantinedUntil.Get(candidate)
	return ok && until > nowMs
}

func (h *FollowerHealth) CorrelatedStall(policy *EvictionPolicy, members []coretypes.NodeId, nowMs uint64) bool {
	if len(members) < 2 {
		return false
	}
	for _, member := range members {
		health, ok := h.members.Get(member)
		if !ok {
			return false
		}
		since := health.outstandingSince
		if since == nil || arith.SatSubU64(nowMs, *since) < policy.BackstopMs {
			return false
		}
	}
	return true
}

func (h *FollowerHealth) ProbeDue(member string, nowMs, quietMs uint64) bool {
	health, ok := h.members.Get(member)
	if !ok {
		return true
	}
	if health.outstandingSince != nil {
		return false
	}
	if len(health.samples) == 0 {
		return true
	}
	return arith.SatAddU64(health.samples[len(health.samples)-1].CompletedAtMs, quietMs) < nowMs
}
