package replicator

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"os"
	"sync/atomic"

	"github.com/superfly/ltx"

	"github.com/Cell-Objects/mitosis-go/go/internal/facets/place"
	"github.com/Cell-Objects/mitosis-go/go/internal/replica/client"
	"github.com/Cell-Objects/mitosis-go/go/internal/replica/layout"
	"github.com/Cell-Objects/mitosis-go/go/internal/replica/restore"
	"github.com/Cell-Objects/mitosis-go/go/internal/testhooks"
)

type cellKey struct {
	cell  string
	epoch uint64
}

func compareKeys(a, b cellKey) int {
	return cmp.Or(cmp.Compare(a.cell, b.cell), cmp.Compare(a.epoch, b.epoch))
}

func (k cellKey) String() string { return fmt.Sprintf("%s epoch %d", k.cell, k.epoch) }

type proofs struct {
	shippedTXID atomic.Uint64
	durableTXID atomic.Uint64
}

type cell struct {
	key                        cellKey
	client                     *client.Object
	dbPath                     string
	metaPath                   string
	vfs                        string
	hydrated                   atomic.Bool
	rebuildable                bool
	remembered                 remembered
	headMs, comparedMs, agedMs atomic.Uint64
	sum                        atomic.Pointer[ltx.Pos]
	beginning                  semaphore

	lock         semaphore
	closed       bool
	captured     ltx.TXID
	refusals     int
	refusedMs    uint64
	unreadable   bool
	unlistedSaid bool
	unlistedMs   uint64
	ended        atomic.Pointer[ltx.TXID]

	*proofs
	uploadedTXID atomic.Uint64
	percellTXID  atomic.Uint64

	reqSeq     atomic.Uint64
	syncedSeq  atomic.Uint64
	shippedSeq atomic.Uint64

	submittedSeq  atomic.Uint64
	submittedTXID atomic.Uint64

	line           atomic.Pointer[line]
	folderSeq      atomic.Uint64
	awaitedSeq     atomic.Uint64
	lineTurn       semaphore
	uploads        slots
	facetUploads   semaphore
	facetDownloads restore.Slots
	noting         atomic.Bool
	noteFailures   int

	syncing      atomic.Bool
	lastSyncMs   atomic.Uint64
	captureSeq   atomic.Uint64
	captureStart atomic.Uint64

	runOver atomic.Bool
	deleted atomic.Bool
	ready   broadcast

	compaction *compaction
}

func raise(mark *atomic.Uint64, to uint64) {
	for {
		current := mark.Load()
		if to <= current || mark.CompareAndSwap(current, to) {
			return
		}
	}
}

func (c *cell) percellCoverage() uint64 {
	covered := c.percellTXID.Load()
	if c.compaction != nil {
		covered = max(covered, c.compaction.compactedTXID.Load())
	}
	return covered
}

func (c *cell) creditPercell(txid uint64) {
	raise(&c.percellTXID, txid)
	raise(&c.durableTXID, txid)
}

type sample struct{ tickets uint64 }

func (c *cell) sample(nowMs uint64) sample {
	tickets := c.reqSeq.Load()
	if c.captureSeq.Load() < tickets {
		c.captureStart.Store(nowMs)
		raise(&c.captureSeq, tickets)
	}
	return sample{tickets}
}

type staged struct {
	sample   sample
	position uint64
	rows     []Row
	failed   error
}

var (
	errClosed      = errors.New("the capture is closed")
	errNotResident = errors.New("the cell is not resident")
)

func (r *Replicator) stage(ctx context.Context, c *cell, after *atomic.Uint64, skip func(txid uint64) bool) (staged, error) {
	beside := after != &c.uploadedTXID && place.IsFacet(c.key.cell) && c.remembered.unchanged()
	if beside && c.noting.Load() {
		return staged{}, errNoteFirst
	}
	out := staged{sample: c.sample(r.clock.MonoMs())}
	ctx, stageSpan := beginProofStage(ctx, c, out.sample.tickets, after)
	if stageSpan != nil {
		defer stageSpan.End()
	}
	if beside {
		if !c.lock.tryAcquire() {
			return staged{}, errNoteFirst
		}
	} else if err := c.lock.acquire(ctx); err != nil {
		return staged{}, err
	}
	defer r.releaseCaptured(c)
	if err := r.captureLocked(ctx, c, out.sample); err != nil {
		return staged{}, err
	}
	if after == &c.submittedTXID {
		testhooks.Pause("ship.captured", c.key.cell, func() string {
			return fmt.Sprintf("epoch=%d tickets=%d position=%d", c.key.epoch, out.sample.tickets, c.captured)
		})
	}
	out.position = uint64(c.captured)
	if out.position > after.Load() {
		if beside && c.remembered.unchanged() {
			r.putNoteBeside(c)
			return staged{}, errNoteFirst
		}
		if err := r.begin(ctx, c); err != nil {
			return staged{}, err
		}
	}
	for txid := after.Load() + 1; txid <= out.position; txid++ {
		body, err := os.ReadFile(layout.FilePath(c.metaPath, 0, ltx.TXID(txid), ltx.TXID(txid)))
		if err != nil {
			if skip != nil && skip(txid) {
				continue
			}
			out.failed = fmt.Errorf("read staged l0 %d: %w", txid, err)
			break
		}
		out.rows = append(out.rows, Row{txid, body})
	}
	return out, nil
}

func (c *cell) hasEnded() bool { return c.ended.Load() != nil }

func (r *Replicator) captureLocked(ctx context.Context, c *cell, s sample) error {
	if c.hasEnded() || c.unreadable {
		return errClosed
	}
	captured, err := r.engine.Capture(ctx, c.key.cell, c.key.epoch, s.tickets)
	c.noteAnswer(err, r.clock.MonoMs())
	if err != nil {
		return fmt.Errorf("capture %s: %w", c.key, err)
	}
	if captured.Seq != s.tickets {
		return fmt.Errorf("capture %s: the engine answered for ticket %d, not %d", c.key, captured.Seq, s.tickets)
	}
	if captured.Pos.TXID < c.captured {
		return fmt.Errorf("capture %s: the position went back from %d to %d", c.key, c.captured, captured.Pos.TXID)
	}
	c.captured = captured.Pos.TXID
	c.sum.Store(&captured.Pos)
	return nil
}

func (r *Replicator) creditBucket(c *cell, s sample, txid uint64) bool {
	if r.isHalted() {
		return false
	}
	raise(&c.durableTXID, txid)
	proofMark(context.Background(), c.key, s.tickets, "credit", "bucket")
	raise(&c.syncedSeq, s.tickets)
	r.proved(c)
	return true
}

func (r *Replicator) creditFleet(c *cell, s sample, txid uint64) bool {
	if r.isHalted() {
		return false
	}
	raise(&c.shippedTXID, txid)
	proofMark(context.Background(), c.key, s.tickets, "credit", "fleet")
	raise(&c.shippedSeq, s.tickets)
	r.proved(c)
	return true
}

func (r *Replicator) proved(c *cell) {
	raise(&r.lastProofMs, r.clock.MonoMs())
	c.ready.notify()
}
