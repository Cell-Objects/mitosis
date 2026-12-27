package cells

import (
	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
)

type Road struct {
	Held       option.Opt[core.Epoch]
	Recoveries uint32
}

type Start interface{ isStart() }

type (
	ReadOwner struct {
		Road     Road
		LostHere bool
		Confirm  bool
	}
	Resume struct{ Epoch core.Epoch }
)

func (ReadOwner) isStart() {}
func (Resume) isStart()    {}

type Next interface{ isNext() }

type (
	Claim struct {
		Claim      core.Claim
		Recoveries uint32
	}
	Restore struct{ Spec core.RestoreSpec }
)

func (Claim) isNext()   {}
func (Restore) isNext() {}

type Via interface{ isVia() }

type (
	Cold struct {
		Resume bool
	}
	InPlace struct{}
)

func (Cold) isVia()    {}
func (InPlace) isVia() {}

type Stop interface{ isStop() }

type (
	Evict   struct{ Eviction Eviction }
	CleanUp struct {
		Cold bool
	}
	Swap  struct{}
	Reset struct{}
)

func (Evict) isStop()   {}
func (CleanUp) isStop() {}
func (Swap) isStop()    {}
func (Reset) isStop()   {}

type Eviction struct {
	Rebalance bool
	Notify    []core.RequestId
}

type Run struct {
	Epoch     core.Epoch
	Heap      option.Opt[core.HeapId]
	Version   uint64
	StopComes bool
}

type Running struct {
	Run   Run
	Saves option.Opt[Saves]
	Live  LiveSockets
}

type Saves struct {
	Position uint64
}
