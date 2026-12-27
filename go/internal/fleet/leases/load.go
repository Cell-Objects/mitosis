package leases

import (
	"context"
	"log/slog"
	"sync/atomic"

	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/records"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/format"
	"github.com/Cell-Objects/mitosis-go/go/internal/trace"
)

type HostSample struct {
	CPUPercentX100        uint64
	RssBytes              uint64
	InUseBytes            uint64
	CgroupWorkingSetBytes option.Opt[uint64]
	CgroupCurrentBytes    option.Opt[uint64]
	OpenFds               uint64
	FdLimit               uint64
}

type LiveLoad struct {
	Sample             atomic.Pointer[HostSample]
	OwnedCells         atomic.Uint64
	OwnershipConfirmed atomic.Bool
	PlacementWeight    atomic.Uint64
	ResidentCells      atomic.Uint64
	HostWebsockets     atomic.Uint64
	Pressured          atomic.Bool
	MemoryHeadroom     atomic.Bool
	ShedCells          atomic.Uint64
	Restoring          atomic.Uint64
	RebalancePaused    atomic.Bool
	Draining           atomic.Bool
	NoCells            atomic.Bool
	Containers         func() map[string]uint64 `optional:"the lease says that this node runs no containers: true until containers are served"`
}

func (l *LiveLoad) Record(wallMs uint64) records.NodeLoad {
	var sample HostSample
	if stored := l.Sample.Load(); stored != nil {
		sample = *stored
	}
	rss := max(sample.RssBytes, 1)
	load := records.NodeLoad{
		SampledMs:             wallMs,
		BucketFormat:          option.Some(format.BucketFormat),
		ResidentCells:         uint(l.ResidentCells.Load()),
		HostWebsockets:        uint(l.HostWebsockets.Load()),
		RssBytes:              rss,
		InUseBytes:            option.Some(min(max(sample.InUseBytes, 1), rss)),
		CgroupWorkingSetBytes: sample.CgroupWorkingSetBytes,
		CgroupCurrentBytes:    sample.CgroupCurrentBytes,
		CPUPercentX100:        sample.CPUPercentX100,
		OpenFds:               sample.OpenFds,
		FdLimit:               sample.FdLimit,
		Pressured:             l.Pressured.Load(),
		MemoryHeadroom:        option.Some(l.MemoryHeadroom.Load()),
		ShedCells:             l.ShedCells.Load(),
		Restoring:             l.Restoring.Load(),
		RebalancePaused:       option.Some(l.RebalancePaused.Load()),
		Draining:              option.Some(l.Draining.Load()),
		NoCells:               l.NoCells.Load(),
	}
	if l.OwnershipConfirmed.Load() {
		load.OwnedCells = option.Some(uint(l.OwnedCells.Load()))
	}
	if weight := l.PlacementWeight.Load(); weight > 0 {
		load.PlacementWeight = option.Some(weight)
	}
	if l.Containers != nil {
		load.ContainerInstances = l.Containers()
	}
	if trace.Fleet.On() {
		trace.Fleet.Event(context.Background(), "fleet.leases.load.record", slog.Uint64("wall_ms", wallMs),
			slog.Bool("has_sample", l.Sample.Load() != nil), slog.Bool("owned_published", load.OwnedCells.IsSome()),
			slog.Any("owned_cells", load.OwnedCells), slog.Any("placement_weight", load.PlacementWeight),
			slog.Any("in_use_bytes", load.InUseBytes), slog.Any("memory_headroom", load.MemoryHeadroom),
			slog.Any("rebalance_paused", load.RebalancePaused), slog.Any("draining", load.Draining), trace.Out(load))
	}
	return load
}
