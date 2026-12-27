package records

import (
	"fmt"

	"github.com/Cell-Objects/mitosis-go/go/internal/core/coretypes"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/fleetjson"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/place"
	"github.com/Cell-Objects/mitosis-go/go/internal/logtier"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/decode"
)

func Encode(record any) []byte {
	data, err := fleetjson.Marshal(record)
	if err != nil {
		panic(fmt.Sprintf("records: encode: %v", err))
	}
	return data
}

type Owner struct {
	Node  string `json:"node"`
	Epoch uint64 `json:"epoch"`
}

func (o *Owner) UnmarshalJSON(data []byte) error {
	type plain Owner
	return decode.Into(data, (*plain)(o), decode.Open)
}

func DecodeOwner(data []byte) (Owner, error) { return decode.JSON[Owner](data, decode.Open) }

type NodeLease struct {
	Node           string       `json:"node"`
	ExpiresMs      uint64       `json:"expires_ms"`
	Addr           string       `json:"addr" decode:"default"`
	ProbePublicKey string       `json:"probe_public_key" decode:"default"`
	PeerProtocol   uint16       `json:"peer_protocol" decode:"default"`
	PacedHandoff   bool         `json:"paced_handoff" decode:"default"`
	Generation     string       `json:"ownership_index_generation" decode:"default"`
	Log            *NodeLog     `json:"-"`
	Load           NodeLoad     `json:"load" decode:"default"`
	Follower       bool         `json:"follower,omitempty"`
	Released       bool         `json:"released,omitempty" decode:"default"`
	Machine        string       `json:"machine,omitempty" decode:"default"`
	Place          place.ID     `json:"place,omitzero"`
	Start          uint64       `json:"start,omitempty"`
	Writer         place.Writer `json:"writer,omitzero"`
	Held           place.Writer `json:"held,omitzero"`
	Returning      *Returning   `json:"returning,omitempty" decode:"optional"`
}

type nodeLeaseFields NodeLease

type nodeLeaseWire struct {
	nodeLeaseFields
	Log *NodeLog `json:"log,omitempty"`
}

func (n NodeLease) MarshalJSON() ([]byte, error) {
	return fleetjson.Marshal(nodeLeaseWire{nodeLeaseFields: nodeLeaseFields(n), Log: n.Log})
}

func (n *NodeLease) UnmarshalJSON(data []byte) error {
	var wire nodeLeaseWire
	err := decode.Into(data, &wire, decode.Open)
	if err != nil {
		return err
	}
	*n = NodeLease(wire.nodeLeaseFields)
	n.Log = wire.Log
	if n.Generation == "" {
		n.Generation = n.ProbePublicKey
	}
	return nil
}

func DecodeNodeLease(data []byte) (NodeLease, error) {
	return decode.JSON[NodeLease](data, decode.Open)
}

func (n NodeLease) CapacityPeer() coretypes.CapacityPeer {
	return coretypes.CapacityPeer{
		Node:            n.Node,
		Addr:            n.Addr,
		ExpiresMs:       n.ExpiresMs,
		PeerProtocol:    n.PeerProtocol,
		SampledMs:       n.Load.SampledMs,
		OwnedCells:      n.Load.OwnedCells,
		PlacementWeight: n.Load.PlacementWeight,
		BucketFormat:    n.Load.BucketFormat,
		ResidentCells:   n.Load.ResidentCells,
		HostWebsockets:  n.Load.HostWebsockets,
		RssBytes:        n.Load.RssBytes,
		InUseBytes:      n.Load.InUseBytes,
		Pressured:       n.Load.Pressured,
		MemoryHeadroom:  n.Load.MemoryHeadroom,
		Restoring:       n.Load.Restoring,
		PacedHandoff:    n.PacedHandoff,
		RebalancePaused: n.Load.RebalancePaused.UnwrapOr(false),
		Draining:        n.Load.Draining.UnwrapOr(false),
	}
}

type NodeLog struct {
	State            string                `json:"state"`
	Epoch            uint64                `json:"epoch"`
	Ensemble         []string              `json:"ensemble" decode:"required"`
	Tiered           uint64                `json:"tiered"`
	MayHaveFleetAcks bool                  `json:"active" decode:"default"`
	Claimant         *string               `json:"-"`
	ClaimedMs        *uint64               `json:"-"`
	Places           map[string]place.Seen `json:"places,omitempty" decode:"optional"`
}

type nodeLogFields NodeLog

type nodeLogWire struct {
	nodeLogFields
	Claimant  *string `json:"claimant"`
	ClaimedMs *uint64 `json:"claimed_ms"`
}

func (l NodeLog) MarshalJSON() ([]byte, error) {
	l.Ensemble = fleetjson.List(l.Ensemble)
	return fleetjson.Marshal(nodeLogWire{
		nodeLogFields: nodeLogFields(l),
		Claimant:      l.Claimant,
		ClaimedMs:     l.ClaimedMs,
	})
}

func (l *NodeLog) UnmarshalJSON(data []byte) error {
	var wire nodeLogWire
	err := decode.Into(data, &wire, decode.Open)
	if err != nil {
		return err
	}
	*l = NodeLog(wire.nodeLogFields)
	l.Claimant = wire.Claimant
	l.ClaimedMs = wire.ClaimedMs
	return nil
}

func DecodeNodeLog(data []byte) (NodeLog, error) { return decode.JSON[NodeLog](data, decode.Open) }

func (l NodeLog) LogState() (state logtier.LogState, ok bool) {
	switch l.State {
	case "open":
		return logtier.LogStateOpen, true
	case "recovering":
		return logtier.LogStateRecovering, true
	case "sealed":
		return logtier.LogStateSealed, true
	}
	return 0, false
}

type NodeLoad struct {
	SampledMs             uint64             `json:"sampled_ms"`
	OwnedCells            option.Opt[uint]   `json:"-"`
	PlacementWeight       option.Opt[uint64] `json:"-"`
	BucketFormat          option.Opt[uint16] `json:"-"`
	ResidentCells         uint               `json:"resident_cells"`
	HostWebsockets        uint               `json:"host_websockets"`
	RssBytes              uint64             `json:"rss_bytes"`
	InUseBytes            option.Opt[uint64] `json:"-"`
	CgroupWorkingSetBytes option.Opt[uint64] `json:"-"`
	CgroupCurrentBytes    option.Opt[uint64] `json:"-"`
	CPUPercentX100        uint64             `json:"cpu_percent_x100"`
	OpenFds               uint64             `json:"open_fds"`
	FdLimit               uint64             `json:"fd_limit"`
	Pressured             bool               `json:"pressured"`
	MemoryHeadroom        option.Opt[bool]   `json:"-"`
	ShedCells             uint64             `json:"shed_cells"`
	Restoring             uint64             `json:"restoring" decode:"default"`
	RebalancePaused       option.Opt[bool]   `json:"-"`
	Draining              option.Opt[bool]   `json:"-"`
	NoCells               bool               `json:"no_cells,omitempty" decode:"default"`
	ContainerInstances    map[string]uint64  `json:"container_instances,omitempty" decode:"default"`
}

type nodeLoadFields NodeLoad

type nodeLoadWire struct {
	nodeLoadFields
	OwnedCells            *uint   `json:"owned_cells"`
	PlacementWeight       *uint64 `json:"placement_weight"`
	BucketFormat          *uint16 `json:"bucket_format"`
	InUseBytes            *uint64 `json:"in_use_bytes"`
	CgroupWorkingSetBytes *uint64 `json:"cgroup_working_set_bytes"`
	CgroupCurrentBytes    *uint64 `json:"cgroup_current_bytes"`
	MemoryHeadroom        *bool   `json:"memory_headroom"`
	RebalancePaused       *bool   `json:"rebalance_paused"`
	Draining              *bool   `json:"draining"`
}

func (l NodeLoad) MarshalJSON() ([]byte, error) {
	return fleetjson.Marshal(nodeLoadWire{
		nodeLoadFields:        nodeLoadFields(l),
		OwnedCells:            fleetjson.Ptr(l.OwnedCells),
		PlacementWeight:       fleetjson.Ptr(l.PlacementWeight),
		BucketFormat:          fleetjson.Ptr(l.BucketFormat),
		InUseBytes:            fleetjson.Ptr(l.InUseBytes),
		CgroupWorkingSetBytes: fleetjson.Ptr(l.CgroupWorkingSetBytes),
		CgroupCurrentBytes:    fleetjson.Ptr(l.CgroupCurrentBytes),
		MemoryHeadroom:        fleetjson.Ptr(l.MemoryHeadroom),
		RebalancePaused:       fleetjson.Ptr(l.RebalancePaused),
		Draining:              fleetjson.Ptr(l.Draining),
	})
}

func (l *NodeLoad) UnmarshalJSON(data []byte) error {
	var wire nodeLoadWire
	err := decode.Into(data, &wire, decode.Open)
	if err != nil {
		return err
	}
	*l = NodeLoad(wire.nodeLoadFields)
	l.OwnedCells = fleetjson.Opt(wire.OwnedCells)
	l.PlacementWeight = fleetjson.Opt(wire.PlacementWeight)
	l.BucketFormat = fleetjson.Opt(wire.BucketFormat)
	l.InUseBytes = fleetjson.Opt(wire.InUseBytes)
	l.CgroupWorkingSetBytes = fleetjson.Opt(wire.CgroupWorkingSetBytes)
	l.CgroupCurrentBytes = fleetjson.Opt(wire.CgroupCurrentBytes)
	l.MemoryHeadroom = fleetjson.Opt(wire.MemoryHeadroom)
	l.RebalancePaused = fleetjson.Opt(wire.RebalancePaused)
	l.Draining = fleetjson.Opt(wire.Draining)
	return nil
}

func DecodeNodeLoad(data []byte) (NodeLoad, error) { return decode.JSON[NodeLoad](data, decode.Open) }
