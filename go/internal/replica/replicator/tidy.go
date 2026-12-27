package replicator

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/superfly/ltx"

	"github.com/Cell-Objects/mitosis-go/go/internal/history/contents"
	"github.com/Cell-Objects/mitosis-go/go/internal/history/shelf"
	"github.com/Cell-Objects/mitosis-go/go/internal/history/tidy"
	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
	"github.com/Cell-Objects/mitosis-go/go/internal/replica/client"
	"github.com/Cell-Objects/mitosis-go/go/internal/replica/layout"
)

func (r *Replicator) shelf(cell string) shelf.Shelf { return shelf.New(r.store, r.config.Prefix, cell) }

type remembered struct {
	mu       sync.Mutex
	known    bool
	begins   contents.List
	folders  []uint64
	noteless bool
	asOpened bool
	room     contents.List
}

func (m *remembered) begin(room shelf.Room) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.known, m.begins, m.folders, m.room, m.noteless, m.asOpened = true, room.List, room.Folders, room.List, !room.Noted, true
}

func (m *remembered) sum(sum ltx.Checksum) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if sum != 0 {
		m.begins.Sum = uint64(sum)
	}
}

func (m *remembered) unchanged() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.asOpened
}

func (m *remembered) needsNote() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.noteless
}

func (r *Replicator) begin(ctx context.Context, c *cell) error {
	if err := r.pin(ctx, c); err != nil {
		return err
	}
	c.remembered.mu.Lock()
	defer c.remembered.mu.Unlock()
	c.remembered.asOpened = false
	return nil
}

func (r *Replicator) pin(ctx context.Context, c *cell) error {
	if !c.remembered.needsNote() {
		return nil
	}
	if err := c.beginning.acquire(ctx); err != nil {
		return err
	}
	defer c.beginning.release()
	if !c.remembered.needsNote() {
		return nil
	}
	if r.isHalted() {
		return context.Cause(r.ctx)
	}
	c.remembered.mu.Lock()
	begins := c.remembered.begins
	c.remembered.mu.Unlock()
	if err := r.shelf(c.key.cell).PutNote(ctx, c.key.epoch, begins); err != nil {
		return err
	}
	c.remembered.mu.Lock()
	defer c.remembered.mu.Unlock()
	c.remembered.noteless = false
	return nil
}

func (m *remembered) put(p contents.Package) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.room = contents.List{Packages: append(slices.Clip(m.room.Packages), p), UpTo: max(m.room.UpTo, p.To)}
}

func (m *remembered) due(limits contents.Limits) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	_, due := m.room.Due(limits)
	return due || len(m.folders) > limits.Folders
}

type tidied struct {
	upTo            uint64
	packages        int
	folded, deleted int
	merged          int
	mergedBytes     int64
}

func (t tidied) worked() bool { return t.folded > 0 || t.merged > 0 || t.deleted > 0 }

func (r *Replicator) tidy(ctx context.Context, c *cell) (done tidied, err error) {
	s, folder := r.shelf(c.key.cell), c.key.epoch
	begins, folders, err := r.beginning(ctx, c, s)
	if err != nil {
		return done, err
	}
	found, err := s.Look(ctx, folder)
	if err != nil {
		return done, err
	}
	room, err := begins.With(found)
	if err != nil {
		return done, fmt.Errorf("the packages of %s: %w", c.key, err)
	}

	folded, err := r.fold(ctx, c, room.UpTo)
	if err != nil {
		return done, err
	}
	if done.folded = len(folded); done.folded > 0 {
		found = append(found, folded...)
		if room, err = begins.With(found); err != nil {
			return done, fmt.Errorf("the packages of %s: %w", c.key, err)
		}
	}

	from, due := room.Due(r.config.Limits)
	if due {
		merged, err := tidy.Merge(ctx, s, room.Packages[from:], folder, filepath.Join(filepath.Dir(c.dbPath), "merge.ltx"), r.putInto(c))
		if err != nil {
			return done, fmt.Errorf("tidy %s: %w", c.key, err)
		}
		done.merged, done.mergedBytes = len(room.Packages)-from, merged.Bytes
		found = append(found, merged)
		if room, err = begins.With(found); err != nil {
			return done, fmt.Errorf("the packages of %s: %w", c.key, err)
		}
	}
	c.remembered.mu.Lock()
	c.remembered.room = room
	c.remembered.mu.Unlock()
	done.upTo, done.packages = room.UpTo, len(room.Packages)
	raise(&c.compaction.compactedTXID, room.UpTo)

	if c.vfs != "" && !c.hydrated.Load() {
		return done, nil
	}
	done.deleted, err = r.clear(ctx, c, s, room, found, folders, due || len(folders) > r.config.Limits.Folders)
	return done, err
}

func (r *Replicator) beginning(ctx context.Context, c *cell, s shelf.Shelf) (contents.List, []uint64, error) {
	c.remembered.mu.Lock()
	known, begins, folders := c.remembered.known, c.remembered.begins, c.remembered.folders
	c.remembered.mu.Unlock()
	if known {
		return begins, folders, nil
	}
	begins, err := s.Begins(ctx, c.key.epoch)
	if err != nil {
		return contents.List{}, nil, err
	}
	if folders, err = s.Folders(ctx); err != nil {
		return contents.List{}, nil, err
	}
	folders = slices.DeleteFunc(folders, func(folder uint64) bool { return folder >= c.key.epoch })
	c.remembered.mu.Lock()
	defer c.remembered.mu.Unlock()
	c.remembered.known, c.remembered.begins, c.remembered.folders = true, begins, folders
	return begins, folders, nil
}

const (
	foldRows  = 256
	foldBytes = 64 << 20
)

func (r *Replicator) fold(ctx context.Context, c *cell, upTo uint64) ([]contents.Package, error) {
	raise(&c.compaction.compactedTXID, upTo)
	if r.unfolded(c) < r.config.Compaction.MinTXIDs {
		return nil, nil
	}
	c.compaction.fetcher.reset()
	defer c.compaction.fetcher.reset()
	located, err := c.compaction.fetcher.Rows(ctx)
	if err != nil {
		return nil, err
	}
	bySave := make(map[uint64]client.LocatedRow, len(located))
	for _, row := range located {
		bySave[row.Row.TXID] = row
	}
	var rows []Row
	size := 0
	for save := upTo + 1; len(rows) < foldRows && size < foldBytes; save++ {
		row, ok := bySave[save]
		if !ok {
			break
		}
		body, err := os.ReadFile(layout.FilePath(c.metaPath, 0, ltx.TXID(save), ltx.TXID(save)))
		if err != nil {
			if body, err = c.compaction.fetcher.Fetch(ctx, row); err != nil {
				return nil, fmt.Errorf("fold save %d of %s: %w", save, c.key, err)
			}
		}
		rows, size = append(rows, Row{save, body}), size+len(body)
	}
	if len(rows) == 0 {
		return nil, nil
	}
	return r.putRows(ctx, c, rows)
}

func (r *Replicator) putInto(c *cell) tidy.Put {
	return func(ctx context.Context, level int, from, to uint64, src io.ReaderAt, size int64) error {
		if err := r.begin(ctx, c); err != nil {
			return err
		}
		if r.isHalted() {
			return context.Cause(r.ctx)
		}
		_, err := c.client.WriteLTXFileFrom(ctx, level, ltx.TXID(from), ltx.TXID(to), src, size)
		return err
	}
}

func (r *Replicator) clear(ctx context.Context, c *cell, s shelf.Shelf, room contents.List, there []contents.Package, folders []uint64, older bool) (int, error) {
	var left, empty []uint64
	for _, folder := range folders {
		if slices.ContainsFunc(room.Packages, func(p contents.Package) bool { return p.Folder == folder }) {
			left = append(left, folder)
		} else {
			empty = append(empty, folder)
		}
	}
	if !older {
		left, empty = folders, nil
	}
	for _, folder := range empty {
		found, err := s.Look(ctx, folder)
		if err != nil {
			return 0, err
		}
		there = append(there, found...)
	}
	unneeded, kept, err := r.aged(ctx, c, s, room.Unneeded(c.key.epoch, there))
	if err != nil {
		return 0, err
	}
	if len(unneeded) == 0 && len(empty) == 0 {
		return 0, nil
	}
	ours, err := r.owns(ctx, c.key.cell, c.key.epoch)
	if err != nil || !ours {
		decided(ctx, "tidy.keep", c.key.cell, c.key.epoch, "not_ours_for_sure", func() any { return map[string]any{"ours": ours, "error": fmt.Sprint(err)} })
		return 0, err
	}
	if len(empty) > 0 {
		if err := s.PutMark(ctx, c.key.epoch); err != nil {
			return 0, fmt.Errorf("mark the old folders of %s: %w", c.key, err)
		}
	}
	notes := slices.DeleteFunc(empty, func(folder uint64) bool {
		return slices.ContainsFunc(kept, func(p contents.Package) bool { return p.Folder == folder })
	})
	if err := s.Delete(ctx, unneeded, notes); err != nil {
		return 0, fmt.Errorf("delete old packages of %s: %w", c.key, err)
	}
	c.remembered.mu.Lock()
	c.remembered.folders = left
	c.remembered.mu.Unlock()
	return len(unneeded), nil
}

func (r *Replicator) aged(ctx context.Context, c *cell, s shelf.Shelf, unneeded []contents.Package) (gone, kept []contents.Package, err error) {
	for _, p := range unneeded {
		if p.Level == 0 {
			gone = append(gone, p)
		} else {
			kept = append(kept, p)
		}
	}
	if len(kept) == 0 || !every(&c.agedMs, r.clock.MonoMs(), hourMs) {
		return gone, kept, nil
	}
	put := map[contents.Package]time.Time{}
	folders := map[uint64]bool{c.key.epoch: true}
	for _, p := range kept {
		folders[p.Folder] = true
	}
	for folder := range folders {
		if err := s.Ages(ctx, folder, func(p contents.Package, at time.Time) { put[p] = at }); err != nil {
			return nil, nil, err
		}
	}
	before := time.UnixMilli(int64(r.clock.WallMs())).Add(-milliseconds(r.config.KeepMs))
	old := func(p contents.Package) bool {
		for q, at := range put {
			if q != p && q.Level > 0 && q.From <= p.From && q.To >= p.To && !at.After(before) && !at.Before(put[p]) {
				return true
			}
		}
		return false
	}
	if !slices.ContainsFunc(kept, old) {
		r.log.Info("old packages stay for a while", "event", "old_packages_kept", "cell", c.key.cell, "epoch", c.key.epoch, "packages", len(kept))
		return gone, kept, nil
	}
	started := r.clock.MonoMs()
	proven, _, err := tidy.Fsck(ctx, s)
	if err != nil {
		r.log.Error("a room is not whole, so none of its old packages goes", "event", "room_not_whole", "cell", c.key.cell, "epoch", c.key.epoch, logline.Error(err))
		return nil, unneeded, nil
	}
	r.log.Info("a room is proven, and its old packages go", "event", "room_proven", "cell", c.key.cell, "epoch", c.key.epoch, "save", proven.UpTo,
		"packages", len(proven.Packages), "ms", r.clock.MonoMs()-started)
	return append(gone, slices.DeleteFunc(slices.Clone(kept), func(p contents.Package) bool { return !old(p) })...), slices.DeleteFunc(kept, old), nil
}

const (
	minuteMs = 60 * 1000
	hourMs   = 60 * minuteMs
)

func every(last *atomic.Uint64, now, period uint64) bool {
	if at := last.Load(); at != 0 && now < at+period {
		return false
	}
	last.Store(max(now, 1))
	return true
}

func (r *Replicator) putHead(ctx context.Context, c *cell) {
	upTo := c.percellCoverage()
	if c.remembered.unchanged() || upTo == 0 {
		return
	}
	head := shelf.Head{UpTo: upTo}
	if at := c.sum.Load(); at != nil && uint64(at.TXID) == upTo {
		head.Sum = uint64(at.PostApplyChecksum)
	}
	if err := r.shelf(c.key.cell).PutHead(ctx, c.key.epoch, head); err != nil {
		r.log.Warn("the head of a cell was not put", "cell", c.key.cell, "epoch", c.key.epoch, logline.Error(err))
	}
}
