package takeover

import (
	"bytes"
	"cmp"
	"context"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"slices"
	"time"

	"github.com/superfly/ltx"

	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/place"
	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
	"github.com/Cell-Objects/mitosis-go/go/internal/nodelog/recovery"
	"github.com/Cell-Objects/mitosis-go/go/internal/nodelog/transport"
	"github.com/Cell-Objects/mitosis-go/go/internal/nodelog/wire"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
	"github.com/Cell-Objects/mitosis-go/go/internal/replica/bundle"
	"github.com/Cell-Objects/mitosis-go/go/internal/replica/ltxfmt"
	"github.com/Cell-Objects/mitosis-go/go/internal/testhooks"
	"github.com/Cell-Objects/mitosis-go/go/internal/trace"
)

func (r *Recoverer) foldSession(ctx context.Context, held *claim, tails rows, loss *lossPass) (foldStats, error) {
	prefix := "log/" + held.dead + "/bundle/"
	bundles, err := during(ctx, held, func(ctx context.Context) ([]recovery.Bundle, error) {
		return r.Bucket.List(ctx, prefix)
	})
	if err != nil {
		return foldStats{}, fmt.Errorf("list retained recovery bundles for %s: %w", held.dead, err)
	}
	windows := recovery.GatherWindows(bundles, r.GatherWindow)
	stats := foldStats{bundles: len(bundles), windows: len(windows)}
	var progress *recovery.Progress
	for at, window := range windows {
		started := r.Clock.Now()
		gathered, err := r.readBundles(ctx, held, window)
		if err != nil {
			return stats, err
		}
		if at == len(windows)-1 {
			maps.Copy(gathered, tails)
		}
		for _, data := range gathered {
			stats.bytes += uint64(len(data))
		}
		read := r.Clock.Now()
		stats.read += read - started
		if len(gathered) == 0 {
			continue
		}
		if progress == nil {
			if progress, err = r.loadProgress(ctx, held); err != nil {
				return stats, err
			}
		}
		uploaded, err := r.upload(ctx, held, progress, gathered, loss)
		stats.rows += uploaded
		stats.upload += r.Clock.Now() - read
		if err != nil {
			return stats, err
		}
	}
	return stats, r.recordDropped(ctx, loss)
}

func (r *Recoverer) readBundles(ctx context.Context, held *claim, keys []string) (rows, error) {
	gathered := rows{}
	type object struct {
		key  string
		body []byte
	}
	err := unordered(ctx, held, uploadConcurrency, keys,
		func(ctx context.Context, key string) (object, error) {
			body, found, err := outcome.Get(r.Bucket.Get(ctx, key))
			if err != nil {
				return object{}, fmt.Errorf("read retained recovery bundle %s: %w", key, err)
			}
			if !found {
				return object{}, fmt.Errorf("listed recovery bundle %s disappeared", key)
			}
			return object{key, body}, nil
		},
		func(got object, err error) error {
			if err := cmp.Or(held.beat(ctx), err); err != nil {
				return err
			}
			located, err := bundle.DecodeRows(got.body)
			if err != nil {
				return fmt.Errorf("decode retained recovery bundle %s: %w", got.key, err)
			}
			for _, row := range located {
				data, err := bundle.Slice(got.body, row)
				if err != nil {
					return fmt.Errorf("read a row from recovery bundle %s: %w", got.key, err)
				}
				key := rowKey{row.Cell, row.CellEpoch, row.TXID}
				if _, ok := gathered[key]; !ok {
					gathered[key] = data
				}
			}
			return nil
		})
	return gathered, err
}

type txRow struct {
	txid uint64
	data []byte
}

type cellRows struct {
	cell  string
	epoch uint64
	rows  []txRow
}

func byCell(gathered rows) []cellRows {
	keys := slices.SortedFunc(maps.Keys(gathered), func(a, b rowKey) int {
		return cmp.Or(cmp.Compare(a.cell, b.cell), cmp.Compare(a.epoch, b.epoch), cmp.Compare(a.txid, b.txid))
	})
	var cells []cellRows
	for _, key := range keys {
		last := len(cells) - 1
		if last < 0 || cells[last].cell != key.cell || cells[last].epoch != key.epoch {
			cells = append(cells, cellRows{cell: key.cell, epoch: key.epoch})
			last++
		}
		cells[last].rows = append(cells[last].rows, txRow{key.txid, gathered[key]})
	}
	return cells
}

func (c *cellRows) dropThrough(txid uint64) {
	c.rows = slices.DeleteFunc(c.rows, func(row txRow) bool { return row.txid <= txid })
}

func (r *Recoverer) upload(ctx context.Context, held *claim, progress *recovery.Progress, gathered rows, loss *lossPass) (int, error) {
	cells := byCell(gathered)
	if progress != nil {
		for at := range cells {
			if through, known := progress.Through(cells[at].cell, cells[at].epoch); known {
				cells[at].dropThrough(through)
			}
		}
		cells = slices.DeleteFunc(cells, func(cell cellRows) bool { return len(cell.rows) == 0 })
	}
	if loss != nil && r.truncates {
		var err error
		if cells, err = r.truncate(ctx, held, loss, cells); err != nil {
			return 0, err
		}
	}
	type done struct {
		recovery.CoveredCell
		rows int
	}
	count := 0
	err := unordered(ctx, held, uploadConcurrency, cells,
		func(ctx context.Context, cell cellRows) (done, error) {
			through := cell.rows[len(cell.rows)-1].txid
			cell.dropThrough(r.Cells.CoveredTxid(ctx, cell.cell, cell.epoch, through))
			if err := r.uploadCell(ctx, cell); err != nil {
				return done{}, err
			}
			testhooks.Pause("recover.uploading", cell.cell, func() string { return fmt.Sprintf("epoch=%d", cell.epoch) })
			return done{recovery.CoveredCell{Cell: cell.cell, Epoch: cell.epoch, Through: through}, len(cell.rows)}, nil
		},
		func(cell done, err error) error {
			if err != nil {
				return err
			}
			count += cell.rows
			if progress == nil {
				return nil
			}
			r.completed(ctx, held, progress, cell.CoveredCell)
			return held.beat(ctx)
		})
	return count, err
}

func (r *Recoverer) uploadCell(ctx context.Context, cell cellRows) error {
	if len(cell.rows) == 0 {
		return nil
	}
	if merged, ok := r.mergeRows(cell.rows); ok {
		return r.uploadSegment(ctx, cell, cell.rows[0].txid, cell.rows[len(cell.rows)-1].txid, merged)
	}
	for _, row := range cell.rows {
		if err := r.uploadSegment(ctx, cell, row.txid, row.txid, row.data); err != nil {
			return err
		}
	}
	return nil
}

func (r *Recoverer) uploadSegment(ctx context.Context, cell cellRows, minTxid, maxTxid uint64, data []byte) error {
	for attempt := uint64(1); ; attempt++ {
		err := r.Cells.UploadRawL0(ctx, cell.cell, cell.epoch, minTxid, maxTxid, data)
		if err == nil {
			return nil
		}
		if attempt > 4 || ctx.Err() != nil {
			return fmt.Errorf("recovery upload %s e%d t%d-%d: %w", cell.cell, cell.epoch, minTxid, maxTxid, err)
		}
		r.Log.Warn("recovery upload refused; backing off",
			logline.Error(err), "cell", cell.cell, "min_txid", minTxid, "attempt", attempt)
		jitter := (minTxid * 2654435761 >> 27) % 97
		if err := sleep(ctx, r.Clock, time.Duration(150<<attempt+jitter)*time.Millisecond); err != nil {
			return err
		}
	}
}

func (r *Recoverer) mergeRows(chain []txRow) ([]byte, bool) {
	if len(chain) < 2 {
		return nil, false
	}
	readers := make([]io.Reader, len(chain))
	for at, row := range chain {
		if at > 0 && row.txid != chain[at-1].txid+1 {
			return nil, false
		}
		readers[at] = bytes.NewReader(row.data)
	}
	var merged bytes.Buffer
	if _, err := ltxfmt.Compact(&merged, readers, ltxfmt.CompactOptions{HeaderFlags: ltx.HeaderFlagNoChecksum}); err != nil {
		r.Log.Warn("recovery tail merge failed; per-row fallback", logline.Error(err), "rows", len(chain))
		return nil, false
	}
	return merged.Bytes(), true
}

func (r *Recoverer) FoldCell(ctx context.Context, cell string) (err error) {
	ctx, sp := span(ctx, "nodelog.takeover.fold_cell", trace.Cell(cell), slog.String("session", r.Session))
	defer func() { sp.End(trace.Err(err)) }()
	current, found, err := outcome.Get(r.Records.Read(ctx, r.Session))
	if err != nil {
		return err
	}
	if !found {
		return fmt.Errorf("fold session %s has no log record", r.Session)
	}
	gathered := rows{}
	proven := false
	for _, member := range current.Log.Ensemble.Keys() {
		entries, whole := r.liveTail(ctx, member, current.placeOf(member), current.Log.Epoch, cell)
		proven = proven || whole
		for _, entry := range entries {
			key := rowKey{entry.Cell, entry.CellEpoch, entry.Txid}
			if _, ok := gathered[key]; !ok && entry.Cell == cell {
				gathered[key] = entry.Bytes
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if current.mayHaveFleetAcks() && !proven {
		return fmt.Errorf("fold session %s has no complete follower tail for %s", r.Session, cell)
	}
	testhooks.Pause("fold.tails_read", cell, func() string { return fmt.Sprintf("session=%s rows=%d", r.Session, len(gathered)) })
	uncovered, err := r.uncoveredRows(ctx, cell)
	if err != nil {
		return err
	}
	maps.Copy(gathered, uncovered)
	if len(gathered) == 0 {
		return nil
	}
	uploaded, err := r.upload(ctx, nil, nil, gathered, nil)
	if err != nil {
		return err
	}
	r.Log.Info("folded a quietly stranded tail before reactivation", "cell", cell, "uploaded", uploaded)
	return nil
}

func (r *Recoverer) liveTail(ctx context.Context, member string, want place.ID, epoch uint64, cell string) (entries []wire.Entry, whole bool) {
	log := r.Log.With("cell", cell, "member", member)
	lease, found, err := outcome.Get(r.Members.ReadNodeLease(ctx, member))
	if err != nil || !found {
		log.Warn("live-session fold could not find a member's lease", logline.Error(err))
		return nil, false
	}
	tail, err := r.Followers.Tail(ctx, transport.Target{Node: member, Addr: lease.Addr, Place: want}, wire.TailReq{Leader: r.Session})
	if err != nil {
		log.Warn("live-session fold could not read a follower tail", logline.Error(err))
		return nil, false
	}
	if tail.Range.FragmentEpoch != epoch {
		log.Warn("live-session fold received a different fragment epoch",
			"record_epoch", epoch, "tail_epoch", tail.Range.FragmentEpoch)
		return nil, false
	}
	slices.SortStableFunc(tail.Entries, func(a, b wire.Entry) int { return cmp.Compare(a.Seq, b.Seq) })
	whole = tail.Range.Complete && wire.TailCoversSealedRange(tail.Range.Base, tail.Range.End, tail.Entries)
	if !whole {
		log.Warn("live-session fold rejected an incomplete follower tail", "tail_range", tail.Range)
	}
	return tail.Entries, whole
}
