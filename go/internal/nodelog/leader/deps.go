package leader

import (
	"context"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/core/coretypes"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/bucket"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/place"
	"github.com/Cell-Objects/mitosis-go/go/internal/logtier"
	"github.com/Cell-Objects/mitosis-go/go/internal/nodelog/leader/record"
	"github.com/Cell-Objects/mitosis-go/go/internal/nodelog/wire"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
)

type Bucket interface {
	Lookup(ctx context.Context, key string) outcome.Read[[]byte]
	Put(ctx context.Context, key string, body []byte) error
	GetBlob(ctx context.Context, key string, r bucket.Range, conditions bucket.BlobConditions) outcome.Read[bucket.BlobRead]
}

type Records interface {
	Read(ctx context.Context, session string) outcome.Read[record.Record]
}

type Peers interface {
	ReadCapacityPeers(ctx context.Context) ([]coretypes.CapacityPeer, error)
}

type FollowerEligibility interface {
	MayFollow(node string) bool
	PlaceOf(node string) place.Seen
}

type Coverage interface {
	AllFragmentRowsTiered() bool
	AllShippedTiered() bool
	AllTailsTiered() bool
	CoveredTxid(ctx context.Context, cell string, epoch, needed uint64) uint64
}

type Health interface {
	With(f func(*logtier.FollowerHealth))
}

type Member struct {
	Node  string
	Addr  string
	Place place.ID
	Start uint64
}

type Transport interface {
	Open(members []Member, settings Settings, clock Clock) Lanes
	Probe(ctx context.Context, member Member, req *wire.AppendReq) (ProbeResult, error)
}

type Lanes interface {
	Submit(req *wire.AppendReq) []Answer
	Admit() bool
	Run(ctx context.Context, stop <-chan struct{})
	Close()
}

type Answer func(ctx context.Context) Reply

type Reply struct {
	Confirmed bool
	Node      string
	End       uint64
}

type ProbeResult uint8

const (
	ProbeFailed ProbeResult = iota
	ProbeAnswered
	ProbeIncapable
)

type Clock interface {
	WallMs() uint64
	Now() time.Duration
	NewTimer(d time.Duration) (fired <-chan time.Time, stop func() bool)
}

func monoMs(c Clock) uint64 { return uint64(c.Now() / time.Millisecond) }
