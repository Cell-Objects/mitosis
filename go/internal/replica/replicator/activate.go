package replicator

import (
	"cmp"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/superfly/ltx"

	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/facets/place"
	"github.com/Cell-Objects/mitosis-go/go/internal/history/shelf"
	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
	restorepolicy "github.com/Cell-Objects/mitosis-go/go/internal/policy/restore"
	"github.com/Cell-Objects/mitosis-go/go/internal/replica/ltxerr"
	"github.com/Cell-Objects/mitosis-go/go/internal/replica/paged"
	"github.com/Cell-Objects/mitosis-go/go/internal/replica/restore"
)

const cleanupTimeout = 10 * time.Second

type Activation struct {
	Path     string
	Restored bool
	VFS      string
}

func (r *Replicator) Restore(ctx context.Context, name string, spec core.RestoreSpec, allowPaged bool) (out Activation, err error) {
	ctx, span := callSpan(ctx, "restore", name, spec.Epoch, func() any {
		return map[string]any{"spec": spec, "allow_paged": allowPaged}
	})
	defer func() { endCall(span, func() any { return out }, err) }()
	key := cellKey{name, spec.Epoch}
	if err := r.admits(key); err != nil {
		return Activation{}, err
	}
	ctx, cancel := r.bind(ctx)
	defer cancel()
	defer r.turn(key)()

	path := r.dbPath(key)
	if err := os.MkdirAll(filepath.Dir(path), 0o777); err != nil {
		return Activation{}, err
	}
	c := r.newCell(key, path)
	existed, unexamined := fileAt(path)

	a := activation{r: r, cell: c}
	restored, err := a.begin(ctx, spec, allowPaged, existed, unexamined)
	if a.kept && errors.Is(err, errNotTheRoom) {
		r.log.Warn("a kept local base is damaged; the cell is restored from the bucket",
			"event", "preserved_base_damaged", "cell", name, "epoch", spec.Epoch, logline.Error(err))
		a.undo(ctx)
		if err = r.admits(key); err != nil {
			return Activation{}, err
		}
		r.clearLocal(c, false, Closed{})
		c = r.newCell(key, path)
		a = activation{r: r, cell: c, distrust: true}
		restored, err = a.begin(ctx, spec, allowPaged, existed, unexamined)
	}
	if err == nil && c.rebuildable {
		r.clearFacets(name)
	}
	if err == nil {
		err = r.install(c)
	}
	if err != nil {
		a.undo(ctx)
		return Activation{}, err
	}
	r.queueIfDue(c)
	return Activation{Path: path, Restored: restored, VFS: c.vfs}, nil
}

func (r *Replicator) turn(key cellKey) (over func()) {
	r.cellsMu.Lock()
	defer r.cellsMu.Unlock()
	r.turning[key]++
	return func() {
		r.cellsMu.Lock()
		defer r.cellsMu.Unlock()
		if r.turning[key]--; r.turning[key] == 0 {
			delete(r.turning, key)
		}
	}
}

func (a *activation) begin(ctx context.Context, spec core.RestoreSpec, allowPaged, existed bool, unexamined error) (restored bool, err error) {
	restored, err = a.restore(ctx, spec, allowPaged)
	if err == nil && !restored && unexamined != nil {
		err = fmt.Errorf("examine the local database of %s: %w", a.cell.key, unexamined)
	}
	if err != nil {
		return restored, err
	}
	a.cell.rebuildable = !spec.ResumeLocal && !(!restored && existed)
	if err := a.open(ctx, !restored && existed); err != nil || !a.pins {
		return restored, err
	}
	if err := a.r.pin(ctx, a.cell); err != nil {
		return restored, fmt.Errorf("pin what %s begins with: %w", a.cell.key, err)
	}
	return restored, nil
}

func (a *activation) settled(spec core.RestoreSpec, room shelf.Room) bool {
	before := spec.Epoch - 1
	return a.r.ledger.endedInOrder(a.cell.key.cell, before) || spec.Prior.IsNone() && room.Newest == before
}

var errNotTheRoom = errors.New("the database is not the one that was saved")

func (r *Replicator) admits(key cellKey) error {
	if r.tasks.isStopped() {
		return r.stopCause()
	}
	if place.IsFacet(key.cell) && r.GivenUp(place.Room(key.cell), key.epoch) {
		return fmt.Errorf("%s: %w", key, errUnreadable)
	}
	r.stoppedMu.Lock()
	defer r.stoppedMu.Unlock()
	if r.stopped[key] != nil {
		return fmt.Errorf("the close of %s is incomplete", key)
	}
	return nil
}

func (r *Replicator) install(c *cell) error {
	r.closeGate.Lock()
	defer r.closeGate.Unlock()
	if err := r.admits(c.key); err != nil {
		return err
	}
	r.cellsMu.Lock()
	defer r.cellsMu.Unlock()
	if err := r.findLine(c); err != nil {
		return err
	}
	c.uploads = r.uploadsOf(c)
	r.cells[c.key] = c
	return nil
}

func (r *Replicator) newCell(key cellKey, path string) *cell {
	c := &cell{
		key:       key,
		beginning: newSemaphore(1),
		client:    r.clientFor(key),
		dbPath:    path,
		metaPath:  metaPath(path),
		lock:      newSemaphore(1),
		proofs:    &proofs{},
	}
	now := max(r.clock.MonoMs(), 1)
	c.lastSyncMs.Store(now)
	c.headMs.Store(now)
	c.comparedMs.Store(now)
	if r.config.Compaction != nil {
		c.compaction = &compaction{cell: c, run: newSemaphore(1), fetcher: &sinkFetcher{r: r, key: key}}
	}
	return c
}

func (c *cell) seed(txid uint64) {
	c.uploadedTXID.Store(txid)
	c.percellTXID.Store(txid)
	c.durableTXID.Store(txid)
	c.shippedTXID.Store(txid)
	c.submittedTXID.Store(txid)
}

type activation struct {
	r              *Replicator
	cell           *cell
	pins           bool
	opened         bool
	goesOn         *Continuation
	pages          uint32
	sum            ltx.Checksum
	kept, distrust bool
	restored       *restoreTiming
}

func (a *activation) undo(ctx context.Context) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cleanupTimeout)
	defer cancel()
	if a.opened {
		if _, err := a.r.closeCapture(ctx, a.cell); err != nil {
			a.r.log.Warn("close of a failed activation", "cell", a.cell.key.cell, "epoch", a.cell.key.epoch, logline.Error(err))
			if errors.Is(err, ErrUnanswered) {
				a.r.keepStopped(a.cell, true)
			}
		}
	}
	if a.cell.vfs != "" {
		if err := a.r.engine.UnregisterPaged(ctx, a.cell.vfs); err != nil {
			a.r.log.Warn("drop of a paged registration", "vfs", a.cell.vfs, logline.Error(err))
		}
	}
}

func (a *activation) restore(ctx context.Context, spec core.RestoreSpec, allowPaged bool) (bool, error) {
	r, key, path := a.r, a.cell.key, a.cell.dbPath
	if spec.ResumeLocal {
		present, err := fileAt(path)
		if err != nil {
			return false, err
		}
		decided(ctx, "restore.source", key.cell, key.epoch, "resume_local", func() any { return map[string]any{"path": path, "present": present} })
		if !present {
			return false, fmt.Errorf("clean reload database is missing: %s", path)
		}
		r.log.Info("resumed clean local replica", "cell", key.cell, "epoch", key.epoch)
		return true, nil
	}
	if spec.Fresh {
		decided(ctx, "restore.source", key.cell, key.epoch, "fresh", func() any { return nil })
		return false, nil
	}
	if err := r.foldTails(ctx, key); err != nil {
		return false, err
	}

	timing := restoreTiming{started: time.Now()}
	var room shelf.Room
	var err error
	if err := r.downloadsOf(key).Do(ctx, func() { room, err = r.shelf(key.cell).Last(ctx, key.epoch) }); err != nil {
		return false, err
	}
	a.pins = err == nil && !a.settled(spec, room)
	if err != nil || room.UpTo == 0 {
		decided(ctx, "restore.room", key.cell, key.epoch, "not_there", func() any { return map[string]any{"error": fmt.Sprint(err), "pins": a.pins} })
		if a.pins {
			a.cell.remembered.begin(room)
		}
		return false, err
	}
	decided(ctx, "restore.room", key.cell, key.epoch, "found", func() any {
		return map[string]any{"packages": len(room.Packages), "up_to": room.UpTo, "newest": room.Newest, "folders": len(room.Folders), "pins": a.pins}
	})
	timing.lookup = time.Since(timing.started)
	timing.from = room.Newest
	if err := outcome.Removed(os.Remove(path)); err != nil {
		return false, err
	}
	here := false
	if !a.distrust && restorepolicy.PreviousEpochReusable(key.epoch, spec.TookOver) {
		if here, err = a.takeKept(ctx, room); err != nil {
			return false, err
		}
	}
	if !here {
		if err := a.fetch(ctx, room, allowPaged, &timing); err != nil {
			return false, err
		}
		a.restored = &timing
	}
	return true, a.goOn(room)
}

const foldRounds = 2

func (r *Replicator) foldTails(ctx context.Context, key cellKey) error {
	tails := r.ledger.tailsBelow(key.cell)
	for round := 0; len(tails) > 0; round++ {
		if round == foldRounds {
			return fmt.Errorf("fold bundle tail for %s: a stream below it left another one during each of %d folds", key.cell, foldRounds)
		}
		decided(ctx, "restore.fold_tails", key.cell, key.epoch, "ended_activations_here", func() any {
			count := 0
			for _, epochs := range tails {
				count += len(epochs)
			}
			return map[string]any{"tails": count}
		})
		sinks := r.registered()
		if sinks == nil {
			return fmt.Errorf("%s has an un-drained bundle tail and no bundle sink", key.cell)
		}
		if err := sinks.bundler.FoldCells(ctx, slices.Sorted(maps.Keys(tails))); err != nil {
			return fmt.Errorf("fold bundle tail for %s: %w", key.cell, err)
		}
		for name, epochs := range tails {
			r.ledger.creditFolded(epochs)
			r.ledger.dropTails(name, epochs)
		}
		tails = r.ledger.tailsBelow(key.cell)
	}
	return nil
}

func (a *activation) takeKept(ctx context.Context, room shelf.Room) (bool, error) {
	r, key := a.r, a.cell.key
	switch base := preservedBase(r.dbPath(cellKey{key.cell, key.epoch - 1})).(type) {
	case outcome.Found[kept]:
		if base.Value.upTo != room.UpTo {
			decided(ctx, "restore.source", key.cell, key.epoch, "kept_file_is_another_save", func() any {
				return map[string]any{"kept": base.Value.upTo, "bucket": room.UpTo}
			})
			return false, nil
		}
		if err := os.Rename(base.Value.path, a.cell.dbPath); err != nil {
			return false, err
		}
		r.ledger.preservedOf(r.config.Watch).forget(base.Value.path)
		removeIfEmpty(filepath.Dir(base.Value.path))
		a.kept, a.sum = true, base.Value.sum
		decided(ctx, "restore.source", key.cell, key.epoch, "preserved_base", func() any { return map[string]any{"base": base.Value.path} })
		r.log.Info("reused local eviction snapshot", "cell", key.cell, "epoch", key.epoch)
		return true, nil
	case outcome.Failed[kept]:
		r.log.Warn("a kept local base cannot be examined; the cell is restored from the bucket",
			"event", "preserved_base_unreadable", "cell", key.cell, "epoch", key.epoch, logline.Error(base.Err))
	case outcome.Absent[kept]:
	}
	return false, nil
}

func (a *activation) fetch(ctx context.Context, room shelf.Room, allowPaged bool, timing *restoreTiming) error {
	r, key := a.r, a.cell.key
	plan := shelf.Plan(room.List)
	files := r.shelf(key.cell).Files(room.List)
	timing.stats = planStats(plan)
	paged := allowPaged && r.config.PagedRestore && timing.stats.Bytes >= r.config.PagedMinBytes
	decided(ctx, "restore.source", key.cell, key.epoch, map[bool]string{true: "paged", false: "bucket"}[paged], func() any {
		return map[string]any{"bytes": timing.stats.Bytes, "paged_min_bytes": r.config.PagedMinBytes, "files": len(plan)}
	})
	if paged {
		timing.paged = true
		started := time.Now()
		if err := a.page(ctx, files, plan); err != nil {
			return err
		}
		timing.mapped = time.Since(started)
		return nil
	}
	var err error
	if timing.stats, err = restore.FromPlan(ctx, files, a.cell.dbPath, plan, r.downloadsOf(key)); err != nil {
		return fmt.Errorf("restore %s from e%d: %w", key, timing.from, err)
	}
	a.sum = timing.stats.Sum
	return nil
}

func (a *activation) goOn(room shelf.Room) error {
	if said := ltx.Checksum(room.Sum); said != 0 && a.sum != 0 && said != a.sum {
		return fmt.Errorf("%s at save %d: the note says sum %s, and the save %s: %w", a.cell.key, room.UpTo, said, a.sum, ltxerr.ErrChecksumMismatch)
	}
	pages := a.pages
	if pages == 0 {
		var err error
		if pages, err = pagesOf(a.cell.dbPath); err != nil {
			return fmt.Errorf("the database of %s: %w", a.cell.key, err)
		}
	}
	a.goesOn = &Continuation{TXID: ltx.TXID(room.UpTo), Commit: pages, Source: room.Newest}
	a.cell.remembered.begin(room)
	a.r.ledger.noteCovered(cellKey{a.cell.key.cell, room.Newest}, room.UpTo)
	return nil
}

func pagesOf(path string) (uint32, error) {
	file, err := os.Open(path)
	if err != nil {
		return 0, err
	}
	defer func() { _ = file.Close() }()
	var head [18]byte
	if _, err := io.ReadFull(file, head[:]); err != nil {
		return 0, err
	}
	info, err := file.Stat()
	if err != nil {
		return 0, err
	}
	size := int64(binary.BigEndian.Uint16(head[16:]))
	if size == 1 {
		size = 65536
	}
	if size < 512 || info.Size()%size != 0 {
		return 0, fmt.Errorf("%d bytes are no whole number of pages of %d", info.Size(), size)
	}
	return uint32(info.Size() / size), nil
}

func (a *activation) page(ctx context.Context, files shelf.Files, plan []ltx.FileInfo) error {
	r, c := a.r, a.cell
	pages, err := paged.BuildPageMap(ctx, files, plan)
	if err != nil {
		return fmt.Errorf("paged map %s: %w", c.key, err)
	}
	vfs := fmt.Sprintf("paged-%s-e%d-%d", c.key.cell, c.key.epoch, r.vfsSerial.Add(1))
	registration := Paged{
		VFS: vfs, Path: c.dbPath, PageSize: pages.PageSize, Commit: pages.Commit,
		HydrateBytesPerSecond: r.config.HydrateBytesPerSecond,
	}
	var lost error
	registration.Objects, registration.Runs = pageRuns(pages, func(info ltx.FileInfo) string {
		p, err := files.Locate(info.Level, info.MinTXID, info.MaxTXID)
		if err != nil {
			lost = err
		}
		return r.shelf(c.key.cell).Key(p)
	})
	if lost != nil {
		return lost
	}
	c.vfs = vfs
	decided(ctx, "restore.page_map", c.key.cell, c.key.epoch, "runs_bounded_by_readahead", func() any {
		return map[string]any{"vfs": vfs, "pages": len(pages.Pages), "runs": len(registration.Runs), "objects": len(registration.Objects),
			"commit": pages.Commit, "page_size": pages.PageSize}
	})
	if err := r.engine.RegisterPaged(ctx, registration); err != nil {
		return fmt.Errorf("register paged vfs %s: %w", c.key, err)
	}
	a.pages = pages.Commit
	return nil
}

const pageRunBytes = 1 << 20

func pageRuns(pages *paged.PageMap, keyOf func(ltx.FileInfo) string) (objects []string, runs []PageRun) {
	maxPages := max(uint32(pageRunBytes/max(uint64(pages.PageSize), 1)), 1)
	index := map[string]int{}
	for _, page := range slices.Sorted(maps.Keys(pages.Pages)) {
		at := pages.Pages[page]
		key := keyOf(at.Info)
		object, ok := index[key]
		if !ok {
			object = len(objects)
			index[key] = object
			objects = append(objects, key)
		}
		if n := len(runs); n > 0 {
			last := &runs[n-1]
			if last.Object == object && last.FirstPage+last.Count == page && last.Offset+last.Len == at.Offset &&
				last.Count < maxPages && last.Len+at.Size <= pageRunBytes {
				last.Count++
				last.Len += at.Size
				continue
			}
		}
		runs = append(runs, PageRun{FirstPage: page, Count: 1, Object: object, Offset: at.Offset, Len: at.Size})
	}
	return objects, runs
}

func (a *activation) open(ctx context.Context, unproved bool) error {
	r, c := a.r, a.cell
	covered := uint64(math.MaxUint64)
	if unproved {
		var err error
		if covered, err = r.ChainEnd(ctx, c.key.cell, c.key.epoch); err != nil {
			return err
		}
	}
	started := time.Now()
	a.opened = true
	opened, err := r.engine.OpenCapture(ctx, OpenCapture{
		Cell: c.key.cell, Epoch: c.key.epoch, Path: c.dbPath, VFS: c.vfs,
		TruncatePages: r.config.truncatePages(c.key.cell), Continue: a.goesOn,
	})
	if err != nil {
		return fmt.Errorf("open managed db %s: %w", c.dbPath, err)
	}
	if a.goesOn != nil {
		sum := opened.Pos.PostApplyChecksum
		if a.sum != 0 && sum != 0 && sum != a.sum {
			return fmt.Errorf("%s at save %d has sum %s, and was saved with %s: %w: %w", c.key, a.goesOn.TXID, sum, a.sum, errNotTheRoom, ltxerr.ErrChecksumMismatch)
		}
		c.remembered.sum(cmp.Or(sum, a.sum))
		r.ledger.noteCovered(c.key, uint64(a.goesOn.TXID))
	}

	if unproved && !opened.Known {
		return fmt.Errorf("cannot prove local replica position for %s", c.key)
	}
	c.captured = opened.Pos.TXID
	if opened.Known {
		c.seed(min(uint64(opened.Pos.TXID), covered))
	}
	if a.restored != nil {
		a.restored.log(r, c.key, time.Since(started))
	}
	return nil
}

func (r *Replicator) VFS(cell string, epoch uint64) (string, error) {
	key := cellKey{cell, epoch}
	c := r.resident(key)
	if c == nil {
		return "", fmt.Errorf("%s: %w", key, errNotResident)
	}
	return c.vfs, nil
}

func (r *Replicator) Hydrated(cell string, epoch uint64) {
	if c := r.resident(cellKey{cell, epoch}); c != nil {
		c.hydrated.Store(true)
	}
}

type restoreTiming struct {
	started        time.Time
	from           uint64
	lookup, mapped time.Duration
	stats          restore.Stats
	paged          bool
}

func planStats(plan []ltx.FileInfo) restore.Stats {
	stats := restore.Stats{Objects: len(plan), ByLevel: map[int]int{}}
	for _, info := range plan {
		stats.Bytes += uint64(max(info.Size, 0))
		stats.ByLevel[info.Level]++
		stats.MaxTXID = max(stats.MaxTXID, info.MaxTXID)
	}
	return stats
}

func (t *restoreTiming) log(r *Replicator, key cellKey, opened time.Duration) {
	var levels []string
	for _, level := range slices.Sorted(maps.Keys(t.stats.ByLevel)) {
		levels = append(levels, "L"+strconv.Itoa(level)+":"+strconv.Itoa(t.stats.ByLevel[level]))
	}
	r.log.Info("computed restore plan", "event", "restore_plan",
		"cell", key.cell, "epoch", t.from, "to", key.epoch, "txid", uint64(t.stats.MaxTXID),
		"objects", t.stats.Objects, "bytes", t.stats.Bytes, "levels", strings.Join(levels, " "),
		"total_us", time.Since(t.started).Microseconds(), "source_lookup_us", t.lookup.Microseconds(),
		"plan_us", t.stats.Plan.Microseconds(), "map_us", t.mapped.Microseconds(),
		"download_us", t.stats.Download.Microseconds(), "apply_us", t.stats.Apply.Microseconds(),
		"paged", t.paged, "db_open_us", opened.Microseconds())
}
