package registry

import "github.com/Cell-Objects/mitosis-go/go/internal/engine/wire"

type Number int

type Class uint8

const (
	Request Class = iota + 1
	Reply
	Event
	Flow
)

type Lane uint8

const (
	AnyLane Lane = iota
	CellLane
	NodeLane
)

type Owner uint8

const (
	Anyone Owner = iota
	OfRequest
	OfCell
)

type Use uint8

const (
	Served Use = iota + 1
	Own
	Refused
	Unused
	Never
)

type OnInvalid uint8

const (
	Drop OnInvalid = iota + 1
	EndRequest
	FailAnswer
	SettleCapture
	Lost
	CloseSockets
)

type Kind struct {
	Name    string
	Class   Class
	Lane    Lane
	Owner   Owner
	Use     Use
	Invalid OnInvalid
	Waiting string
}

var FromEngine = map[Number]Kind{
	10: {Name: "InitReply", Class: Reply, Lane: NodeLane},
	11: {Name: "LoadGenerationReply", Class: Reply, Lane: NodeLane},
	12: {Name: "AdoptGenerationReply", Class: Reply, Lane: NodeLane},
	13: {Name: "CaptureReply", Class: Reply, Lane: NodeLane},
	14: {Name: "SetSheddingReply", Class: Reply, Lane: NodeLane},
	15: {Name: "CensusReply", Class: Reply, Lane: NodeLane},
	28: {Name: "SetFleetClockReply", Class: Reply, Lane: NodeLane},
	16: {Name: "TrimReply", Class: Reply, Lane: NodeLane},
	17: {Name: "FetchWorkerReply", Class: Reply, Lane: NodeLane, Owner: OfRequest},
	18: {Name: "RpcWorkerReply", Class: Reply, Lane: NodeLane, Owner: OfRequest},
	19: {Name: "QueueBatchReply", Class: Reply, Lane: NodeLane, Owner: OfRequest},

	30: {Name: "OpenCaptureReply", Class: Reply, Lane: CellLane},
	31: {Name: "OpenCellReply", Class: Reply, Lane: CellLane},
	32: {Name: "PublishCellReply", Class: Reply, Lane: CellLane},
	33: {Name: "ReleaseCellReply", Class: Reply, Lane: CellLane},
	34: {Name: "CheckpointReply", Class: Reply, Lane: CellLane},
	35: {Name: "CompareReply", Class: Reply, Lane: CellLane},
	36: {Name: "RegisterPagedReply", Class: Reply, Lane: NodeLane},
	38: {Name: "CloseCaptureReply", Class: Reply, Lane: CellLane},
	39: {Name: "UnregisterPagedReply", Class: Reply, Lane: NodeLane},

	50: {Name: "FetchCellReply", Class: Reply, Lane: CellLane, Owner: OfRequest},
	51: {Name: "RpcCellReply", Class: Reply, Lane: CellLane, Owner: OfRequest},
	52: {Name: "FireAlarmReply", Class: Reply, Lane: CellLane, Owner: OfRequest},
	53: {Name: "WsOpenReply", Class: Reply, Lane: CellLane, Owner: OfRequest},
	54: {Name: "WsInReply", Class: Reply, Lane: AnyLane},
	55: {Name: "WsClosedReply", Class: Reply, Lane: AnyLane},
	57: {Name: "WsAdoptReply", Class: Reply, Lane: CellLane},
	58: {Name: "WsNoteReply", Class: Reply, Lane: NodeLane},

	37: {Name: "PageRunRequest", Class: Request, Use: Own},
	70: {Name: "HoldOutput", Class: Request, Use: Served, Owner: OfRequest},
	71: {Name: "Fetch", Class: Request, Use: Served, Owner: OfRequest},
	72: {Name: "DoCall", Class: Request, Use: Served, Owner: OfRequest},
	73: {Name: "SvcCall", Class: Request, Use: Served, Owner: OfRequest},
	74: {Name: "SvcRpc", Class: Request, Use: Served, Owner: OfRequest},
	75: {Name: "AssetCall", Class: Request, Use: Served, Owner: OfRequest},
	76: {Name: "QueueDispatch", Class: Request, Use: Served, Owner: OfRequest},
	77: {Name: "R2Op", Class: Request, Use: Served, Owner: OfRequest},
	78: {Name: "KvBlob", Class: Request, Use: Served, Owner: OfRequest},
	79: {Name: "Tcp", Class: Request, Use: Served, Owner: OfRequest},
	80: {Name: "Container", Class: Request, Use: Refused, Owner: OfRequest},
	81: {Name: "Facet", Class: Request, Use: Served, Owner: OfCell},
	82: {Name: "WsConnect", Class: Request, Use: Served, Owner: OfRequest},

	83: {Name: "CancelEgress", Class: Event, Use: Own, Invalid: Drop, Waiting: "nobody: the node's answer comes all the same"},
	90: {Name: "Answered", Class: Event, Owner: OfRequest, Use: Unused, Invalid: Drop, Waiting: "nobody"},
	91: {Name: "Retired", Class: Event, Owner: OfRequest, Use: Own, Invalid: EndRequest, Waiting: "the request's record, and a drain that waits for it"},
	92: {Name: "TurnReport", Class: Event, Lane: CellLane, Use: Own, Invalid: Drop,
		Waiting: "nobody: the cell's next answer, its eviction or its stop proves the save"},
	93: {Name: "AlarmMoved", Class: Event, Lane: CellLane, Use: Own, Invalid: Lost, Waiting: "nobody, and the node knows an old alarm until the next move"},
	94: {Name: "ArmWake", Class: Event, Lane: CellLane, Use: Own, Invalid: FailAnswer, Waiting: "the answer of the request that armed the alarm"},
	97: {Name: "CaptureDone", Class: Event, Lane: CellLane, Use: Own, Invalid: SettleCapture, Waiting: "the capture, and every later command of its activation"},
	98: {Name: "GenerationDrained", Class: Event, Lane: NodeLane, Use: Served, Invalid: Lost, Waiting: "what the node keeps of the old generation"},
	99: {Name: "EngineMem", Class: Event, Use: Unused, Invalid: Drop, Waiting: "nobody"},
	102: {Name: "PagedFilled", Class: Event, Use: Own, Invalid: Drop,
		Waiting: "nobody: the cell goes on reading its pages from the bucket"},
	105: {Name: "ConsoleRecord", Class: Event, Use: Own, Invalid: Drop, Waiting: "nobody"},
	106: {Name: "CpuLimitHit", Class: Event, Use: Own, Invalid: Drop, Waiting: "nobody, and /state counts one too few"},

	95:  {Name: "WsOut", Class: Event, Lane: AnyLane, Use: Served, Invalid: CloseSockets, Waiting: "the clients of the sockets it names, which would miss frames"},
	96:  {Name: "WsInStarted", Class: Event, Lane: CellLane, Owner: OfRequest, Use: Served, Invalid: Drop, Waiting: "nobody"},
	103: {Name: "WsState", Class: Event, Lane: CellLane, Use: Served, Invalid: Drop, Waiting: "nobody, and the node knows old metadata"},
	104: {Name: "WsAutoResponse", Class: Event, Lane: CellLane, Use: Served, Invalid: Drop, Waiting: "nobody, and the node knows an old pair"},
	107: {Name: "WsTaken", Class: Event, Lane: NodeLane, Use: Served, Invalid: Drop, Waiting: "the socket's inbound budget, which stays full: the client waits"},

	100: {Name: "StreamFrame", Class: Flow},
	101: {Name: "LaneCredit", Class: Flow},
}

func KindOf(m *wire.FromEngine) Number {
	if m == nil {
		return 0
	}
	r := m.ProtoReflect()
	f := r.WhichOneof(r.Descriptor().Oneofs().ByName("msg"))
	if f == nil {
		return 0
	}
	return Number(f.Number())
}

func Addressed(m *wire.FromEngine) *Problem {
	kind, known := FromEngine[KindOf(m)]
	switch {
	case !known:
		return &Problem{Reason: UnknownField, Field: "msg"}
	case kind.Class == Reply:
		return nil
	case kind.Use == Never:
		return &Problem{Reason: WrongPlace, Field: kind.Name}
	case kind.Lane == CellLane && m.GetCell() == "", kind.Lane == NodeLane && m.GetCell() != "":
		return &Problem{Reason: WrongPlace, Field: kind.Name}
	case kind.Owner == OfRequest && m.GetReqId() == 0:
		return &Problem{Reason: MissingField, Field: kind.Name + ".req_id"}
	case kind.Owner == OfCell && m.GetCell() == "":
		return &Problem{Reason: MissingField, Field: kind.Name + ".cell"}
	case kind.Owner == OfCell && m.GetReqId() != 0:
		return &Problem{Reason: WrongPlace, Field: kind.Name + ".req_id"}
	}
	return nil
}
