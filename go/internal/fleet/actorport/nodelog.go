package actorport

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"github.com/Cell-Objects/mitosis-go/go/internal/actor"
	"github.com/Cell-Objects/mitosis-go/go/internal/nodelog/leader"
	"github.com/Cell-Objects/mitosis-go/go/internal/nodelog/takeover"
	"github.com/Cell-Objects/mitosis-go/go/internal/replica/bundle"
	"github.com/Cell-Objects/mitosis-go/go/internal/replica/client"
	"github.com/Cell-Objects/mitosis-go/go/internal/replica/replicator"
	"github.com/Cell-Objects/mitosis-go/go/internal/testhooks"
	"github.com/Cell-Objects/mitosis-go/go/internal/trace"
)

type Recoverer interface {
	EnsureRecovered(ctx context.Context, prior string) error
	FoldCells(ctx context.Context, cells []string) error
}

var _ Recoverer = (*takeover.Recoverer)(nil)

type LogRecovery struct {
	Recoverer Recoverer `required:"uploads a dead owner's confirmed saves"`
}

var _ actor.LogRecovery = LogRecovery{}

func (l LogRecovery) EnsureRecovered(ctx context.Context, owner string) error {
	return l.Recoverer.EnsureRecovered(ctx, owner)
}

type LogManager interface {
	ShipAtEpoch(epoch uint64, batch []leader.Entry, coveredSeq uint64) *leader.Round
	Pipeline() int
	Admit() bool
	Active() bool
	Epoch() uint64
	BundleActive() bool
	PutBundle(ctx context.Context, entries []bundle.Entry) bool
	RowsFor(ctx context.Context, cell string, epoch uint64) ([]client.LocatedRow, error)
	FetchBundle(ctx context.Context, key string) ([]byte, error)
	FetchBundleRange(ctx context.Context, located client.LocatedRow, offset, length uint64) ([]byte, error)
}

var _ LogManager = (*leader.Manager)(nil)

type LogSink struct {
	Manager   LogManager `required:"ships the saves to the followers"`
	Recoverer Recoverer  `required:"uploads this node's own confirmed saves of a cell that ended"`
}

var (
	_ replicator.Shipper = LogSink{}
	_ replicator.Bundler = LogSink{}
)

func (s LogSink) Ship(epoch uint64, batch []replicator.ShipEntry, covered uint64) replicator.Round {
	entries := make([]leader.Entry, len(batch))
	for i, entry := range batch {
		entries[i] = leader.Entry{Cell: entry.Cell, Epoch: entry.Epoch, TXID: entry.TXID, Bytes: entry.Bytes}
	}
	round := logRound{s.Manager.ShipAtEpoch(epoch, entries, covered)}
	testhooks.PauseCells("ship.submitted", func() []string {
		cells := make([]string, len(batch))
		for i, entry := range batch {
			cells[i] = entry.Cell
		}
		return cells
	}, func() string { return fmt.Sprintf("log_epoch=%d entries=%d", epoch, len(batch)) })
	return round
}

func (s LogSink) Pipeline() int { return s.Manager.Pipeline() }
func (s LogSink) Admit() bool   { return s.Manager.Admit() }
func (s LogSink) Active() bool  { return s.Manager.Active() }
func (s LogSink) Epoch() uint64 { return s.Manager.Epoch() }

func (s LogSink) BundleActive() bool { return s.Manager.BundleActive() }

func (s LogSink) PutBundle(ctx context.Context, entries []bundle.Entry) bool {
	return s.Manager.PutBundle(ctx, entries)
}

func (s LogSink) RowsFor(ctx context.Context, cell string, epoch uint64) ([]client.LocatedRow, error) {
	return s.Manager.RowsFor(ctx, cell, epoch)
}

func (s LogSink) FetchBundle(ctx context.Context, source string) ([]byte, error) {
	return s.Manager.FetchBundle(ctx, source)
}

func (s LogSink) FetchBundleRange(ctx context.Context, row client.LocatedRow, offset, length uint64) ([]byte, error) {
	return s.Manager.FetchBundleRange(ctx, row, offset, length)
}

func (s LogSink) FoldCells(ctx context.Context, cells []string) error {
	return s.Recoverer.FoldCells(ctx, cells)
}

type logRound struct{ round *leader.Round }

func (r logRound) Done() <-chan struct{} { return r.round.Done() }

func (r logRound) LastSeq() (uint64, bool) {
	select {
	case <-r.round.Done():
	default:
		return 0, false
	}
	return r.round.Wait(context.Background())
}

func (r logRound) Release() { r.round.Release() }

type LogCoverage interface {
	AllFragmentRowsTiered() bool
	AllShippedTiered() bool
	AllTailsTiered() bool
	CoveredTXID(ctx context.Context, cell string, epoch, needed uint64) uint64
	UploadRawL0(ctx context.Context, cell string, epoch, minTXID, maxTXID uint64, body []byte) error
	ChainEnd(ctx context.Context, cell string, epoch uint64) (uint64, error)
}

var _ LogCoverage = (*replicator.Replicator)(nil)

type Coverage struct {
	Current func() LogCoverage `required:"the replicator that says which saves are in the bucket"`
}

var (
	_ leader.Coverage = Coverage{}
	_ takeover.Cells  = Coverage{}
)

func (c Coverage) AllFragmentRowsTiered() bool {
	current := c.Current()
	return current != nil && current.AllFragmentRowsTiered()
}

func (c Coverage) AllShippedTiered() bool {
	current := c.Current()
	return current != nil && current.AllShippedTiered()
}

func (c Coverage) AllTailsTiered() bool {
	current := c.Current()
	return current != nil && current.AllTailsTiered()
}

func (c Coverage) CoveredTxid(ctx context.Context, cell string, epoch, needed uint64) uint64 {
	current := c.Current()
	if current == nil {
		if trace.Fleet.On() {
			trace.Fleet.Event(ctx, "fleet.actorport.coverage.no_replicator", trace.Cell(cell), trace.Epoch(epoch),
				slog.String("call", "covered_txid"), slog.Uint64("needed", needed), slog.Uint64("covered", 0))
		}
		return 0
	}
	return current.CoveredTXID(ctx, cell, epoch, needed)
}

func (c Coverage) UploadRawL0(ctx context.Context, cell string, epoch, minTxid, maxTxid uint64, data []byte) error {
	current := c.Current()
	if current == nil {
		if trace.Fleet.On() {
			trace.Fleet.Event(ctx, "fleet.actorport.coverage.no_replicator", trace.Cell(cell), trace.Epoch(epoch),
				slog.String("call", "upload_raw_l0"), slog.Uint64("min_txid", minTxid), slog.Uint64("max_txid", maxTxid),
				slog.Int("bytes", len(data)), trace.Err(errNoReplicator))
		}
		return errNoReplicator
	}
	return current.UploadRawL0(ctx, cell, epoch, minTxid, maxTxid, data)
}

func (c Coverage) ChainEnd(ctx context.Context, cell string, epoch uint64) (uint64, error) {
	current := c.Current()
	if current == nil {
		return 0, errNoReplicator
	}
	return current.ChainEnd(ctx, cell, epoch)
}

var errNoReplicator = errors.New("no replicator runs: the recovered rows cannot be written yet")
