package replicator

import (
	"context"
	"errors"
	"time"

	"github.com/superfly/ltx"

	"github.com/Cell-Objects/mitosis-go/go/internal/alarm/fleetclock"
	"github.com/Cell-Objects/mitosis-go/go/internal/replica/bundle"
	"github.com/Cell-Objects/mitosis-go/go/internal/replica/client"
)

var (
	ErrUnanswered = errors.New("the engine did not answer")
	ErrStillOpen  = errors.New("the application still has the file open")
	ErrRefused    = errors.New("the engine refused the capture")
	ErrEngineLost = errors.New("the cell engine is gone")
	ErrLeaseLost  = errors.New("the node lost its lease")
	ErrStopped    = errors.New("LTX replication stopped")
)

type Engine interface {
	OpenCapture(ctx context.Context, open OpenCapture) (Opened, error)
	Capture(ctx context.Context, cell string, epoch, seq uint64) (Captured, error)
	Checkpoint(ctx context.Context, cell string, epoch uint64, mode CheckpointMode) (CheckpointResult, error)
	Compare(ctx context.Context, cell string, epoch uint64) (Compared, error)
	Close(ctx context.Context, cell string, epoch uint64) (Closed, error)
	RegisterPaged(ctx context.Context, paged Paged) error
	UnregisterPaged(ctx context.Context, vfs string) error
	Lost() <-chan struct{}
}

type OpenCapture struct {
	Cell          string
	Epoch         uint64
	Path          string
	VFS           string
	TruncatePages uint32
	Continue      *Continuation
}

type Continuation struct {
	TXID   ltx.TXID
	Commit uint32
	Source uint64
}

type Opened struct {
	Pos   ltx.Pos
	Known bool
}

type Captured struct {
	Seq uint64
	Pos ltx.Pos
}

type Compared struct {
	Pages   int
	Skipped bool
}

type Closed struct {
	TXID  ltx.TXID
	Sum   ltx.Checksum
	Known bool
}

type CheckpointMode uint8

const (
	CheckpointPassive CheckpointMode = iota + 1
	CheckpointFull
	CheckpointRestart
	CheckpointTruncate
)

type CheckpointResult struct {
	Busy                 bool
	WALFrames, Completed uint32
}

type Paged struct {
	VFS, Path             string
	PageSize              uint32
	Commit                uint32
	Objects               []string
	Runs                  []PageRun
	HydrateBytesPerSecond uint64
}

type PageRun struct {
	FirstPage, Count uint32
	Object           int
	Offset, Len      uint64
}

type ShipEntry struct {
	Cell        string
	Epoch, TXID uint64
	Bytes       []byte
}

type Shipper interface {
	Ship(epoch uint64, batch []ShipEntry, covered uint64) Round
	Pipeline() int
	Admit() bool
	Active() bool
	Epoch() uint64
}

type Round interface {
	Done() <-chan struct{}
	LastSeq() (seq uint64, ok bool)
	Release()
}

type Bundler interface {
	BundleActive() bool
	PutBundle(ctx context.Context, entries []bundle.Entry) bool
	RowsFor(ctx context.Context, cell string, epoch uint64) ([]client.LocatedRow, error)
	FetchBundle(ctx context.Context, source string) ([]byte, error)
	FetchBundleRange(ctx context.Context, row client.LocatedRow, offset, length uint64) ([]byte, error)
	FoldCells(ctx context.Context, cells []string) error
}

type Clock interface {
	WallMs() uint64
	MonoMs() uint64
}

func SystemClock() Clock { return systemClock{time.Now()} }

type systemClock struct{ started time.Time }

func (systemClock) WallMs() uint64 { return uint64(max(fleetclock.Now().UnixMilli(), 0)) }

func (c systemClock) MonoMs() uint64 { return uint64(time.Since(c.started).Milliseconds()) }
