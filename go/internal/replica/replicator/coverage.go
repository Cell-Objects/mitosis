package replicator

import (
	"context"
	"fmt"
	"math"

	"github.com/superfly/ltx"

	"github.com/Cell-Objects/mitosis-go/go/internal/core/coretypes"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
)

const (
	retiredTTLMs       = 5 * 60 * 1000
	retiredAbsentTTLMs = 30 * 1000
)

type retiredMark struct {
	mark    coretypes.Epoch
	marked  bool
	failure error
	readMs  uint64
}

func (r *Replicator) CoveredTXID(ctx context.Context, cell string, epoch, needed uint64) uint64 {
	key := cellKey{cell, epoch}
	resident := r.resident(key)
	known, ok := r.ledger.coveredTXID(key)
	if resident != nil {
		return max(resident.percellCoverage(), known)
	}
	if !ok {
		listed, err := r.clientFor(key).MaxTXIDAllLevels(ctx)
		if err == nil {
			known = uint64(listed)
			r.ledger.noteCovered(key, known)
		}
	}
	if known >= needed {
		return known
	}
	mark, found, err := outcome.Get(r.RetiredMark(ctx, cell))
	if err != nil {
		return known
	}
	if found && epoch < mark {
		return math.MaxUint64
	}
	return known
}

func (l *Ledger) coveredTXID(key cellKey) (uint64, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.isGone(key.cell) {
		return math.MaxUint64, true
	}
	covered, ok := l.covered[key]
	return covered, ok
}

func (l *Ledger) noteCovered(key cellKey, txid uint64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.covered[key] = max(l.covered[key], txid)
}

func (r *Replicator) RetiredMark(ctx context.Context, cell string) outcome.Read[coretypes.Epoch] {
	now := r.clock.MonoMs()
	r.ledger.mu.Lock()
	cached, ok := r.ledger.retired[cell]
	r.ledger.mu.Unlock()
	if ok {
		ttl := uint64(retiredAbsentTTLMs)
		if cached.marked {
			ttl = retiredTTLMs
		}
		if now-min(now, cached.readMs) < ttl {
			return outcome.FromLookup(cached.mark, cached.marked, cached.failure)
		}
	}
	return r.ledger.noteRetired(cell, r.shelf(cell).Mark(ctx), now)
}

func (l *Ledger) noteRetired(cell string, read outcome.Read[coretypes.Epoch], nowMs uint64) outcome.Read[coretypes.Epoch] {
	l.mu.Lock()
	defer l.mu.Unlock()
	cached := l.retired[cell]
	mark, found, err := outcome.Get(read)
	if found && (!cached.marked || mark > cached.mark) {
		cached.mark, cached.marked = mark, true
	}
	if !cached.marked {
		cached.failure = err
	} else {
		cached.failure = nil
	}
	cached.readMs = nowMs
	l.retired[cell] = cached
	return outcome.FromLookup(cached.mark, cached.marked, cached.failure)
}

func (r *Replicator) UploadRawL0(ctx context.Context, cell string, epoch, minTXID, maxTXID uint64, body []byte) (err error) {
	ctx, span := callSpan(ctx, "upload_raw_l0", cell, epoch, func() any {
		return map[string]any{"min_txid": minTXID, "max_txid": maxTXID, "bytes": len(body)}
	})
	defer func() { endCall(span, func() any { return nil }, err) }()
	ctx, cancel := r.bind(ctx)
	defer cancel()
	key := cellKey{cell, epoch}
	if _, err := r.clientFor(key).WriteLTXFile(ctx, 0, ltx.TXID(minTXID), ltx.TXID(maxTXID), body); err != nil {
		return fmt.Errorf("upload recovered l0 %s %d-%d: %w", key, minTXID, maxTXID, err)
	}
	r.ledger.noteCovered(key, maxTXID)
	return nil
}

func (r *Replicator) EpochReplicated(ctx context.Context, cell string, epoch uint64) bool {
	if c := r.resident(cellKey{cell, epoch}); c != nil && c.remembered.unchanged() {
		return true
	}
	_, found, err := outcome.Get(r.clientFor(cellKey{cell, epoch}).HasAnyObject(ctx))
	return err == nil && found
}
