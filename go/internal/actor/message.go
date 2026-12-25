package actor

import (
	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
	"github.com/Cell-Objects/mitosis-go/go/internal/services/wake"
)

type Message interface{ isMessage() }

type RouteResult = option.Result[Routed, core.RequestError]

type GateResult = option.Result[option.Unit, core.RequestError]

type EvictResult = option.Result[core.EvictSuccess, core.EvictError]

type Routed struct {
	Request uint64
	Route   core.Route
}

type ResidentWork interface{ isResidentWork() }

type WorkWebSocket struct{ Websocket uint64 }

type WorkOutputGate struct{}

func (WorkWebSocket) isResidentWork()  {}
func (WorkOutputGate) isResidentWork() {}

type HandoffAccept struct {
	ReleasedEpoch uint64
	Reply         Reply[core.AdoptedCell]
}

type GateTicket struct {
	Channel  core.Channel
	Position option.Opt[uint64]
	Observed option.Opt[uint64]
	Epoch    option.Opt[uint64]
}

func ResponseTicket(position, observed option.Opt[uint64]) GateTicket {
	return GateTicket{Channel: core.ChannelResponse, Position: position, Observed: observed}
}

type HostSample struct {
	CPUPercentX100         uint64
	RssBytes               uint64
	InUseBytes             uint64
	CgroupWorkingSetBytes  option.Opt[uint64]
	CgroupCurrentBytes     option.Opt[uint64]
	OpenFDs                uint64
	FDLimit                uint64
	ContainerReservedBytes uint64
}

type NodeLoad struct {
	Sample             HostSample
	OwnedCells         uint
	OwnershipConfirmed bool
	ResidentCells      uint
	HostWebsockets     uint
	Pressured          bool
	MemoryHeadroom     bool
	Restoring          uint64
	Draining           bool
}

type (
	MsgSampleLoad        struct{ Sample HostSample }
	MsgNudgeNodeLease    struct{}
	MsgBeginPreserve     struct{}
	MsgGenerationChanged struct {
		Generation   uint64
		MaxAgeMs     uint64
		EagerClasses []string
	}
	MsgReleaseAll         struct{}
	MsgRebalance          struct{ Cells uint }
	MsgFleetLeasesSampled struct {
		IssuedMonoMs uint64
		ReceivedMs   uint64
		Peers        []core.CapacityPeer
	}
	MsgDrained struct{ Reply Reply[DrainStatus] }
	MsgRequest struct {
		Request         uint64
		Cell            string
		CapacityHandoff bool
		HandoffAccept   option.Opt[HandoffAccept]
		ResidentWork    ResidentWork
		Reply           Reply[RouteResult]
	}
	MsgCancelRoute      struct{ Request uint64 }
	MsgActivityFinished struct {
		Request      uint64
		Cell         string
		Alarm        wake.AlarmSnapshot
		AlarmCovered bool
	}
	MsgOutput struct {
		Request uint64
		Ticket  GateTicket
		Reply   Reply[GateResult]
	}
	MsgWsOutput struct {
		Request       uint64
		Cell          string
		Frames        Frames
		WritePosition option.Opt[uint64]
		Observed      option.Opt[uint64]
		Reply         Reply[option.Unit]
	}
	MsgWebSocketOpened struct {
		Cell      string
		Websocket uint64
		Kind      core.WebSocketKind
		Reply     Reply[bool]
	}
	MsgWebSocketClosed struct {
		Cell      string
		Websocket uint64
	}
	MsgAlarmObserved struct {
		Cell    string
		Alarm   wake.AlarmSnapshot
		Covered bool
	}
	MsgSaved struct {
		Cell     string
		Epoch    uint64
		Position uint64
	}
	MsgWakeHint struct {
		Cell    string
		EntryMs int64
		Scope   core.WakeHintScope
	}
	MsgEvict struct {
		Cell  string
		Reply Reply[EvictResult]
	}
	MsgInvalidateRemote struct {
		Cell  string
		Node  string
		Epoch uint64
		Reply Reply[option.Unit]
	}
	MsgSnapshot      struct{ Reply Reply[Snapshot] }
	MsgHealth        struct{ Reply Reply[bool] }
	MsgPresence      struct{ Reply Reply[core.PresenceSnapshot] }
	MsgResidentEpoch struct {
		Cell  string
		Reply Reply[option.Opt[uint64]]
	}
	MsgEngineLost struct {
		Engine string
		Reason string
	}
)

func (MsgSampleLoad) isMessage()         {}
func (MsgNudgeNodeLease) isMessage()     {}
func (MsgBeginPreserve) isMessage()      {}
func (MsgGenerationChanged) isMessage()  {}
func (MsgReleaseAll) isMessage()         {}
func (MsgRebalance) isMessage()          {}
func (MsgFleetLeasesSampled) isMessage() {}
func (MsgDrained) isMessage()            {}
func (MsgRequest) isMessage()            {}
func (MsgCancelRoute) isMessage()        {}
func (MsgActivityFinished) isMessage()   {}
func (MsgOutput) isMessage()             {}
func (MsgWsOutput) isMessage()           {}
func (MsgWebSocketOpened) isMessage()    {}
func (MsgWebSocketClosed) isMessage()    {}
func (MsgAlarmObserved) isMessage()      {}
func (MsgSaved) isMessage()              {}
func (MsgWakeHint) isMessage()           {}
func (MsgEvict) isMessage()              {}
func (MsgInvalidateRemote) isMessage()   {}
func (MsgSnapshot) isMessage()           {}
func (MsgHealth) isMessage()             {}
func (MsgPresence) isMessage()           {}
func (MsgResidentEpoch) isMessage()      {}
func (MsgEngineLost) isMessage()         {}

type DrainStatus struct {
	Occupied   uint
	Activating uint
	Quiescing  uint
	Evicting   uint
	Releasing  uint
	Adopting   uint
	HandedOff  uint64
}

func (s DrainStatus) HandoffComplete() bool {
	return s.Occupied == 0 && s.Activating == 0 && s.Quiescing == 0 &&
		s.Evicting == 0 && s.Releasing == 0 && s.Adopting == 0
}

func (s DrainStatus) PreserveComplete() bool { return s.Activating == 0 && s.Evicting == 0 }
