package takeover

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"slices"
	"time"

	"github.com/superfly/ltx"

	facetplace "github.com/Cell-Objects/mitosis-go/go/internal/facets/place"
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

func (r *Recoverer) foldSession(ctx context.Context, held *claim, epoch uint64, tails rows, loss *lossPass) (foldStats, error) {
	prefix := "log/" + held.dead + "/bundle/"
	bundles, err := during(ctx, held, func(ctx context.Context) ([]recovery.Bundle, error) {
		return r.Bucket.List(ctx, prefix)
	})
	if err != nil {
		return foldStats{}, fmt.Errorf("list retained recovery bundles for %s: %w", held.dead, err)
	}
	windows := recovery.GatherWindows(bundles, r.GatherWindow)
	sizes := map[string]uint64{}
	for _, one := range bundles {
		sizes[one.Key] = one.Size
	}
	stats := foldStats{bundles: len(bundles), windows: len(windows)}
	if loss != nil {
		loss.tails = tails
	}
	var progress *recovery.Progress
	for at, window := range windows {
		started := r.Clock.Now()
		gathered, damaged, err := r.readBundles(ctx, held, window, sizes)
		if err != nil {
			return stats, err
		}
		for _, one := range damaged {
			before, err := r.onRecord(ctx, held, besideBundle(held.dead, one.key)+".loss.json")
			if err != nil {
				return stats, err
			}
			if _, err := during(ctx, held, func(ctx context.Context) (struct{}, error) {
				return struct{}{}, r.declareDamagedBundle(ctx, held.dead, one)
			}); err != nil {
				return stats, err
			}
			if loss == nil {
				loss = newLossPass(held.dead, epoch)
				loss.tails = tails
			}
			loss.note, loss.damaged = noteOfDamage, append(loss.damaged, one.key)
			loss.again = loss.again || before
			clear(loss.kept)
			stats.damaged++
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
	if loss != nil {
		stats.dropped = len(loss.dropped) + len(loss.refused)
	}
	return stats, r.recordDropped(ctx, loss)
}

var errCutShort = errors.New("the answer is not the whole object")

func (r *Recoverer) readBundles(ctx context.Context, held *claim, keys []string, sizes map[string]uint64) (rows, []damagedBundle, error) {
	gathered := rows{}
	var damaged []damagedBundle
	read := func(ctx context.Context, key string) (opened, error) {
		body, found, err := outcome.Get(r.Bucket.Get(ctx, key))
		if err != nil {
			return opened{}, fmt.Errorf("read retained recovery bundle %s: %w", key, err)
		}
		if !found {
			return opened{}, fmt.Errorf("listed recovery bundle %s disappeared", key)
		}
		if want := sizes[key]; uint64(len(body)) != want {
			return opened{}, fmt.Errorf("read retained recovery bundle %s: %w: it has %d bytes, and the bundle %d", key, errCutShort, len(body), want)
		}
		return open(key, body), nil
	}
	err := unordered(ctx, held, uploadConcurrency, keys,
		func(ctx context.Context, key string) (opened, error) {
			got, err := read(ctx, key)
			if err == nil && got.reason != nil || errors.Is(err, errCutShort) {
				got, err = read(ctx, key)
			}
			if err == nil && errors.Is(got.reason, bundle.ErrOtherVersion) {
				err = fmt.Errorf("decode retained recovery bundle %s, which a build with another version of the format wrote: %w", key, got.reason)
			}
			return got, err
		},
		func(got opened, err error) error {
			if err := cmp.Or(held.beat(ctx), err); err != nil {
				return err
			}
			for key, data := range got.rows {
				if _, ok := gathered[key]; !ok {
					gathered[key] = data
				}
			}
			if got.reason != nil {
				damaged = append(damaged, got.damagedBundle)
			}
			return nil
		})
	slices.SortFunc(damaged, func(a, b damagedBundle) int { return cmp.Compare(a.key, b.key) })
	return gathered, damaged, err
}

func rowOf(body []byte, row bundle.Row) ([]byte, error) {
	data, err := sliceRow(body, row)
	if err != nil {
		return nil, err
	}
	if len(data) >= 4 && string(data[:3]) == ltx.Magic[:3] && '0' <= data[3] && data[3] <= '9' && data[3] != ltx.Magic[3] {
		return nil, fmt.Errorf("save %d of %s e%d: %w", row.TXID, row.Cell, row.CellEpoch, bundle.ErrOtherVersion)
	}
	header, err := ltxfmt.Verify(data)
	if err != nil {
		return nil, fmt.Errorf("save %d of %s e%d: %w", row.TXID, row.Cell, row.CellEpoch, err)
	}
	if uint64(header.MinTXID) != row.TXID || uint64(header.MaxTXID) != row.TXID {
		return nil, fmt.Errorf("save %d of %s e%d says that it is save %d", row.TXID, row.Cell, row.CellEpoch, header.MaxTXID)
	}
	return data, nil
}

type opened struct {
	rows rows
	damagedBundle
}

func open(key string, body []byte) opened {
	got := opened{rows: rows{}, damagedBundle: damagedBundle{key: key, body: body}}
	located, err := bundle.DecodeRows(body)
	if err != nil {
		got.reason = err
		return got
	}
	got.reason = bundle.NamesAll(body, located)
	for _, row := range located {
		data, err := rowOf(body, row)
		if errors.Is(err, bundle.ErrOtherVersion) {
			got.reason = err
			return got
		}
		if err != nil {
			got.reason, got.lost = err, append(got.lost, row)
			continue
		}
		key := rowKey{row.Cell, row.CellEpoch, row.TXID}
		if _, ok := got.rows[key]; !ok {
			got.rows[key] = data
		}
	}
	return got
}

type txRow struct {
	txid uint64
	data []byte
}

type cellRows struct {
	cell    string
	epoch   uint64
	rows    []txRow
	covered bool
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
	if loss != nil && loss.again {
		if err := r.keepAfterLog(ctx, held, loss, cells); err != nil {
			return 0, err
		}
	}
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
	if loss != nil {
		if err := r.keepAfterLog(ctx, held, loss, cells); err != nil {
			return 0, err
		}
	}
	type done struct {
		recovery.CoveredCell
		rows int
	}
	count := 0
	work := func(ctx context.Context, cell cellRows) (done, error) {
		through := cell.rows[len(cell.rows)-1].txid
		cell.dropThrough(r.Cells.CoveredTxid(ctx, cell.cell, cell.epoch, through))
		if err := r.uploadCell(ctx, cell); err != nil {
			return done{}, err
		}
		testhooks.Pause("recover.uploading", cell.cell, func() string { return fmt.Sprintf("epoch=%d", cell.epoch) })
		return done{recovery.CoveredCell{Cell: cell.cell, Epoch: cell.epoch, Through: through}, len(cell.rows)}, nil
	}
	each := func(cell done, err error) error {
		if err != nil {
			return err
		}
		count += cell.rows
		if progress == nil {
			return nil
		}
		r.completed(ctx, held, progress, cell.CoveredCell)
		return held.beat(ctx)
	}
	slices.SortStableFunc(cells, func(a, b cellRows) int {
		return cmp.Compare(facetplace.Depth(a.cell), facetplace.Depth(b.cell))
	})
	for len(cells) > 0 {
		end := slices.IndexFunc(cells, func(cell cellRows) bool {
			return facetplace.Depth(cell.cell) != facetplace.Depth(cells[0].cell)
		})
		if end < 0 {
			end = len(cells)
		}
		if err := unordered(ctx, held, uploadConcurrency, cells[:end], work, each); err != nil {
			return count, err
		}
		cells = cells[end:]
	}
	return count, nil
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

func (r *Recoverer) FoldCells(ctx context.Context, cells []string) (err error) {
	if len(cells) == 0 {
		return nil
	}
	wanted, cell := setOf(cells), cells[0]
	if len(cells) > 1 {
		cell = fmt.Sprintf("%s and %d more", cell, len(cells)-1)
	}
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
			if _, ok := gathered[key]; !ok && wanted.has(entry.Cell) {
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
	testhooks.Pause("fold.tails_read", cells[0], func() string { return fmt.Sprintf("session=%s rows=%d", r.Session, len(gathered)) })
	uncovered, err := r.uncoveredRows(ctx, wanted)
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

type cellSet map[string]bool

func setOf(cells []string) cellSet {
	set := make(cellSet, len(cells))
	for _, cell := range cells {
		set[cell] = true
	}
	return set
}

func (s cellSet) has(cell string) bool { return s == nil || s[cell] }

func (r *Recoverer) readTail(ctx context.Context, to transport.Target, dead string) (wire.TailResp, error) {
	tail, err := r.Followers.Tail(ctx, to, wire.TailReq{Leader: dead})
	if err != nil {
		return tail, err
	}
	for _, entry := range tail.Entries {
		if err := facetplace.Check(entry.Cell); err != nil {
			return wire.TailResp{}, fmt.Errorf("entry %d of a follower's tail: %w", entry.Seq, err)
		}
	}
	return tail, nil
}

func sliceRow(body []byte, row bundle.Row) ([]byte, error) {
	if err := facetplace.Check(row.Cell); err != nil {
		return nil, err
	}
	return bundle.Slice(body, row)
}

func (r *Recoverer) liveTail(ctx context.Context, member string, want place.ID, epoch uint64, cell string) (entries []wire.Entry, whole bool) {
	log := r.Log.With("cell", cell, "member", member)
	lease, found, err := outcome.Get(r.Members.ReadNodeLease(ctx, member))
	if err != nil || !found {
		log.Warn("live-session fold could not find a member's lease", logline.Error(err))
		return nil, false
	}
	tail, err := r.readTail(ctx, transport.Target{Node: member, Addr: lease.Addr, Place: want}, r.Session)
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
