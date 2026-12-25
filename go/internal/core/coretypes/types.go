package coretypes

import (
	"strconv"

	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
)

type NodeId = string
type Epoch = uint64

type CapacityPeer struct {
	Node            NodeId
	Addr            string
	ExpiresMs       uint64
	PeerProtocol    uint16
	SampledMs       uint64
	OwnedCells      option.Opt[uint]
	PlacementWeight option.Opt[uint64]
	BucketFormat    option.Opt[uint16]
	ResidentCells   uint
	HostWebsockets  uint
	RssBytes        uint64
	InUseBytes      option.Opt[uint64]
	Pressured       bool
	MemoryHeadroom  option.Opt[bool]
	Restoring       uint64
	PacedHandoff    bool
	RebalancePaused bool
	Draining        bool
}

func (p CapacityPeer) ReportsAdoptionCapacity() bool {
	return !p.Pressured && p.MemoryHeadroom != option.Some(false)
}

func UnknownVariant(enum string, value uint8) string {
	return enum + "(" + strconv.FormatUint(uint64(value), 10) + ")"
}

type InstanceCount struct {
	Total   uint64
	Omitted int
}
