package conn

import "time"

type Limits struct {
	LaneWindow           int64
	ConnWindow           int64
	LaneOps              int
	LaneOpBytes          int64
	ConnOps              int
	ConnOpBytes          int64
	LaneSpare, ConnSpare Spare
	Overtake             time.Duration

	Streams      int
	StreamFloor  int64
	StreamWindow int64
	StreamPool   int64
	UnsentData   int64
}

func (l Limits) LaneRequests() int { return l.LaneSpare.from(gate{maxN: l.LaneOps}).maxN }

type Spare struct {
	Ops   int
	Bytes int64
}

func DefaultLimits() Limits {
	return Limits{
		LaneWindow:   1 << 20,
		ConnWindow:   32 << 20,
		LaneOps:      2048,
		LaneOpBytes:  16 << 20,
		ConnOps:      16384,
		ConnOpBytes:  32 << 20,
		LaneSpare:    Spare{48, 1 << 20},
		ConnSpare:    Spare{384, 4 << 20},
		Overtake:     30 * time.Second,
		Streams:      2048,
		StreamFloor:  16 << 10,
		StreamWindow: 256 << 10,
		StreamPool:   32 << 20,
		UnsentData:   4 << 20,
	}
}

const (
	MaxFrame        = 16 << 20
	MaxChunk        = 64 << 10
	ChunkOverhead   = 256
	MessageOverhead = 1 << 10

	maxCredit        = 16 << 20
	maxStreamControl = 8 << 10
	maxCell          = 1 << 10
	maxText          = 1 << 10
	maxDecodeExtra   = 16 << 20

	controlBatch = 256 << 10
	dataBatch    = 128 << 10
	creditLanes  = 64
	idleLanes    = 64
)
