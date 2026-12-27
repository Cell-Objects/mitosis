package takeover

import (
	"context"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/alarm/fleetclock"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/records"
	"github.com/Cell-Objects/mitosis-go/go/internal/logtier"
	"github.com/Cell-Objects/mitosis-go/go/internal/nodelog/recovery"
	"github.com/Cell-Objects/mitosis-go/go/internal/nodelog/transport"
	"github.com/Cell-Objects/mitosis-go/go/internal/nodelog/wire"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
	"github.com/Cell-Objects/mitosis-go/go/internal/replica/bundle"
)

type Record struct {
	Log   logtier.LogRecord
	Lease records.NodeLease
	Token string
}

func (r Record) mayHaveFleetAcks() bool {
	return r.Lease.Log != nil && r.Lease.Log.MayHaveFleetAcks
}

type Records interface {
	Read(ctx context.Context, session string) outcome.Read[Record]
	WriteDead(ctx context.Context, session string, prior Record, next logtier.LogRecord) outcome.Write
}

type Bucket interface {
	Get(ctx context.Context, key string) outcome.Read[[]byte]
	Put(ctx context.Context, key string, body []byte) error
	List(ctx context.Context, prefix string) ([]recovery.Bundle, error)
	ListPage(ctx context.Context, prefix, after string, limit int) (page []recovery.Bundle, more bool, err error)
	DeleteMany(ctx context.Context, keys []string) []string
}

type RawLeases interface {
	ReadLease(ctx context.Context, node string) outcome.Read[records.NodeLease]
}

type Members interface {
	ReadNodeLease(ctx context.Context, node string) outcome.Read[records.NodeLease]
	LeaseTTLMs() uint64
}

type Followers interface {
	Ask(ctx context.Context, to transport.Target) (there bool, err error)
	Seal(ctx context.Context, to transport.Target, request wire.SealReq) (response wire.SealResp, answered bool, err error)
	Tail(ctx context.Context, to transport.Target, request wire.TailReq) (wire.TailResp, error)
}

type Cells interface {
	CoveredTxid(ctx context.Context, cell string, epoch, needed uint64) uint64
	UploadRawL0(ctx context.Context, cell string, epoch, minTxid, maxTxid uint64, data []byte) error
	ChainEnd(ctx context.Context, cell string, epoch uint64) (uint64, error)
}

type RetainedBundle struct {
	Key  string
	Rows []bundle.Row
}

type BundleIndex interface {
	Rows(key string) (rows []bundle.Row, found bool)
	BundlesFor(cell string) []RetainedBundle
	Remove(keys []string)
}

type NewFacets interface {
	RoomsWithNewFacets() []string
}

type Clock interface {
	WallMs() uint64
	Now() time.Duration
	NewTimer(d time.Duration) (fired <-chan time.Time, stop func() bool)
}

type systemClock struct{ origin time.Time }

func NewClock() Clock { return systemClock{origin: time.Now()} }

func (systemClock) WallMs() uint64 { return uint64(max(fleetclock.Now().UnixMilli(), 0)) }

func (c systemClock) Now() time.Duration { return time.Since(c.origin) }

func (systemClock) NewTimer(d time.Duration) (<-chan time.Time, func() bool) {
	timer := time.NewTimer(d)
	return timer.C, timer.Stop
}

func sleep(ctx context.Context, clock Clock, d time.Duration) error {
	fired, stop := clock.NewTimer(d)
	defer stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-fired:
		return nil
	}
}
