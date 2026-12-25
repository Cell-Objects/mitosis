package actorport

import (
	"github.com/Cell-Objects/mitosis-go/go/internal/actor"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/leases"
)

type LoadBoard struct {
	Live *leases.LiveLoad `required:"the load the lease publishes"`
}

var _ actor.LoadBoard = LoadBoard{}

func (b LoadBoard) Store(load actor.NodeLoad) {
	live := b.Live
	live.Sample.Store(&leases.HostSample{
		CPUPercentX100:        load.Sample.CPUPercentX100,
		RssBytes:              load.Sample.RssBytes,
		InUseBytes:            load.Sample.InUseBytes,
		CgroupWorkingSetBytes: load.Sample.CgroupWorkingSetBytes,
		CgroupCurrentBytes:    load.Sample.CgroupCurrentBytes,
		OpenFds:               load.Sample.OpenFDs,
		FdLimit:               load.Sample.FDLimit,
	})
	live.OwnedCells.Store(uint64(load.OwnedCells))
	live.OwnershipConfirmed.Store(load.OwnershipConfirmed)
	live.ResidentCells.Store(uint64(load.ResidentCells))
	live.HostWebsockets.Store(uint64(load.HostWebsockets))
	live.Pressured.Store(load.Pressured)
	live.MemoryHeadroom.Store(load.MemoryHeadroom)
	live.Restoring.Store(load.Restoring)
	live.Draining.Store(load.Draining)
}

func (b LoadBoard) AddShed() { b.Live.ShedCells.Add(1) }
