package authority

import (
	"github.com/Cell-Objects/mitosis-go/go/internal/core"
)

type Lease struct {
	node   core.NodeId
	stage  stage
	ending bool
}

func New(node core.NodeId) *Lease { return &Lease{node: node, stage: notStarted{}} }

func (l *Lease) Clone() *Lease {
	copied := *l
	return &copied
}

type Clocks struct {
	WallMs uint64
	MonoMs uint64
}

func (c Clocks) before(end Clocks) bool { return c.WallMs < end.WallMs && c.MonoMs < end.MonoMs }

type Numbers interface {
	Op() core.OpId
	Timer() uint64
}
