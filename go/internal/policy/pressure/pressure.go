package pressure

import (
	"math"

	"github.com/Cell-Objects/mitosis-go/go/internal/core/arith"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/coretypes"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
)

type PressureConfig struct {
	HighBytes    option.Opt[uint64]
	RssHardBytes option.Opt[uint64]
}

type Latches struct {
	Memory  bool
	RssHard bool
}

type Metric uint8

const (
	MetricInUse Metric = iota
	MetricRss
)

func (m Metric) String() string {
	switch m {
	case MetricInUse:
		return "InUse"
	case MetricRss:
		return "Rss"
	}
	return coretypes.UnknownVariant("Metric", uint8(m))
}

type Load struct {
	ResidentCells          uint
	RssBytes               uint64
	InUseBytes             uint64
	CgroupWorkingSetBytes  option.Opt[uint64]
	CgroupCurrentBytes     option.Opt[uint64]
	ContainerReservedBytes uint64
}

func (l Load) MemoryBytes() uint64 {
	allocatorSlack := arith.SatSubU64(l.RssBytes, l.InUseBytes)
	cgroupInUse := arith.SatSubU64(l.CgroupWorkingSetBytes.UnwrapOr(0), allocatorSlack)
	return arith.SatAddU64(max(l.InUseBytes, cgroupInUse), l.ContainerReservedBytes)
}

func (l Load) HardBytes() uint64 {
	return arith.SatAddU64(l.CgroupCurrentBytes.UnwrapOr(l.RssBytes), l.ContainerReservedBytes)
}

func (l Load) MetricBytes(metric Metric) uint64 {
	if metric == MetricInUse {
		return l.MemoryBytes()
	}
	return l.HardBytes()
}

const ShedMemory = "memory"

const ShedRssHard = "rss-hard"

func usable(bytes uint64) option.Opt[uint64] {
	if bytes > 0 {
		return option.Some(bytes)
	}
	return option.None[uint64]()
}

func PressureConfigFromLimits(totalMemoryBytes, maxRssMb option.Opt[uint64]) PressureConfig {
	highBytes := option.None[uint64]()
	if megabytes, set := maxRssMb.Get(); !set {
		if total, known := totalMemoryBytes.Get(); known {
			highBytes = usable(total / 5 * 4)
		}
	} else if megabytes != 0 {
		highBytes = usable(arith.SatMulU64(megabytes, 1024*1024))
	}
	rssHardBytes := option.None[uint64]()
	if high, ok := highBytes.Get(); ok {
		fallback := uint64(math.MaxUint64)
		if scaled, fits := arith.CheckedMulU64(high, 5); fits {
			fallback = scaled / 4
		}
		limit := option.None[uint64]()
		if total, known := totalMemoryBytes.Get(); known {
			limit = usable(total / 100 * 95)
		}
		rssHardBytes = usable(limit.UnwrapOr(fallback))
	}
	return PressureConfig{HighBytes: highBytes, RssHardBytes: rssHardBytes}
}

func (c PressureConfig) CeilingAboveCap() bool {
	high, hasHigh := c.HighBytes.Get()
	limit, hasLimit := c.RssHardBytes.Get()
	return hasHigh && hasLimit && high >= limit
}

func (c PressureConfig) Classify(s Load, was Latches) (Latches, option.Opt[string]) {
	over := func(ceiling option.Opt[uint64], sample uint64, latched bool) bool {
		value, ok := ceiling.Get()
		return ok && (sample >= value || (latched && sample > lowWatermark(value)))
	}
	latches := Latches{
		Memory:  over(c.HighBytes, s.MemoryBytes(), was.Memory),
		RssHard: over(c.RssHardBytes, s.HardBytes(), was.RssHard),
	}
	switch {
	case latches.RssHard:
		return latches, option.Some(ShedRssHard)
	case latches.Memory:
		return latches, option.Some(ShedMemory)
	}
	return latches, option.None[string]()
}

func lowWatermark(ceiling uint64) uint64 {
	return arith.SatMulU64(ceiling, 4) / 5
}

func (c PressureConfig) HasHeadroom(sample Load) bool {
	below := func(ceiling option.Opt[uint64], bytes uint64) bool {
		value, ok := ceiling.Get()
		return !ok || bytes <= lowWatermark(value)
	}
	return below(c.HighBytes, sample.MemoryBytes()) && below(c.RssHardBytes, sample.HardBytes())
}

func (c PressureConfig) ResumeLine(metric Metric) option.Opt[uint64] {
	ceiling := c.RssHardBytes
	if metric == MetricInUse {
		ceiling = c.HighBytes
	}
	value, ok := ceiling.Get()
	if !ok {
		return option.None[uint64]()
	}
	return option.Some(lowWatermark(value))
}

func WalkMetric(latches Latches) Metric {
	if latches.Memory {
		return MetricInUse
	}
	return MetricRss
}

func ReleaseTarget(residentCells uint) uint {
	return arith.SatSubUint(residentCells, max(residentCells/10, 1))
}

const MaxOutboundPinPercent uint = 50

func MayPinOutbound(pinnedCells uint, ceiling option.Opt[uint]) bool {
	if !ceiling.IsSome() {
		return true
	}
	return pinnedCells < OutboundPins(ceiling, 0)
}

const (
	OutboundFilesShare uint64 = 8
	MinOutboundPins    uint   = 64
	MaxOutboundPins    uint   = 4096
)

func OutboundPins(ceiling option.Opt[uint], openFiles uint64) uint {
	if limit, ok := ceiling.Get(); ok {
		return max(arith.SatMulUint(limit, MaxOutboundPinPercent)/100, 1)
	}
	return max(uint(min(openFiles/OutboundFilesShare, uint64(MaxOutboundPins))), MinOutboundPins)
}
