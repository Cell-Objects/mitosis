package replicator

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"github.com/superfly/ltx"

	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/facets/place"
	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
	"github.com/Cell-Objects/mitosis-go/go/internal/replica/layout"
	"github.com/Cell-Objects/mitosis-go/go/internal/trace"
)

const databaseName = "db.sqlite"

const keptSuffix = ".evicted"

func keptName(upTo uint64, sum ltx.Checksum) string {
	return fmt.Sprintf("db.%d.%016x%s", upTo, uint64(sum), keptSuffix)
}

type kept struct {
	path string
	upTo uint64
	sum  ltx.Checksum
}

func (r *Replicator) dbPath(key cellKey) string {
	return filepath.Join(r.config.Watch, filepath.FromSlash(key.cell), "ltx", "e"+strconv.FormatUint(key.epoch, 10), databaseName)
}

func metaPath(db string) string {
	return filepath.Join(filepath.Dir(db), "."+filepath.Base(db)+"-litestream")
}

func sibling(db, name string) string { return filepath.Join(filepath.Dir(db), name) }

func fileAt(path string) (bool, error) {
	info, found, err := outcome.Get(outcome.File(os.Stat(path)))
	if err != nil || !found {
		return false, err
	}
	return info.Mode().IsRegular(), nil
}

func preservedBase(db string) outcome.Read[kept] {
	entries, found, err := outcome.Get(outcome.File(os.ReadDir(filepath.Dir(db))))
	if err != nil {
		return outcome.Failed[kept]{Err: err}
	}
	var newest kept
	for _, entry := range entries {
		number, ok := strings.CutSuffix(entry.Name(), keptSuffix)
		if !ok || !entry.Type().IsRegular() {
			continue
		}
		var upTo, sum uint64
		n, err := fmt.Sscanf(number, "db.%d.%x", &upTo, &sum)
		if err == nil && n == 2 && upTo >= newest.upTo {
			newest = kept{sibling(db, entry.Name()), upTo, ltx.Checksum(sum)}
		}
	}
	return outcome.FromLookup(newest, found && newest.path != "", nil)
}

func (r *Replicator) LocalCells() ([]core.LocalCell, error) {
	var cells []core.LocalCell
	var unread []error
	roots, err := os.ReadDir(r.config.Watch)
	if err != nil {
		return nil, err
	}
	for _, root := range roots {
		if !root.IsDir() {
			continue
		}
		epochs, _, err := outcome.Get(outcome.File(os.ReadDir(filepath.Join(r.config.Watch, root.Name(), "ltx"))))
		if err != nil {
			unread = append(unread, err)
			continue
		}
		for _, dir := range epochs {
			epoch, ok := layout.ParseEpochDir(dir.Name())
			if !ok {
				continue
			}
			db := r.dbPath(cellKey{root.Name(), epoch})
			live, err := fileAt(db)
			if err != nil {
				unread = append(unread, err)
				continue
			}
			if !live {
				_, preserved, err := outcome.Get(preservedBase(db))
				if err != nil {
					unread = append(unread, err)
					continue
				}
				if !preserved {
					continue
				}
			}

			cells = append(cells, core.LocalCell{Id: root.Name(), Epoch: epoch, Live: live})
		}
	}
	slices.SortFunc(cells, core.LocalCell.Compare)
	return cells, errors.Join(unread...)
}

func (r *Replicator) PruneStaleLive(keep []ResidentEpoch) (pruned int, err error) {
	wanted := map[ResidentEpoch]bool{}
	for _, cell := range keep {
		wanted[cell] = true
	}
	inventory, err := r.LocalCells()
	if err != nil {
		return 0, err
	}
	for _, cell := range inventory {
		if !cell.Live || wanted[ResidentEpoch{cell.Id, cell.Epoch}] {
			continue
		}
		db := r.dbPath(cellKey{cell.Id, cell.Epoch})
		if err := os.RemoveAll(filepath.Dir(db)); err != nil {
			return pruned, err
		}
		r.ledger.preservedOf(r.config.Watch).forgetIn(filepath.Dir(db))
		pruned++
	}
	left := map[ResidentEpoch]bool{}
	inventory, err = r.LocalCells()
	if err != nil {
		return pruned, err
	}
	for _, cell := range inventory {
		left[ResidentEpoch{cell.Id, cell.Epoch}] = true
	}
	for cell := range left {
		if !wanted[cell] {
			return pruned, fmt.Errorf("clean reload inventory mismatch after pruning: expected %d, found %d", len(wanted), len(left))
		}
	}
	if len(left) != len(wanted) {
		return pruned, fmt.Errorf("clean reload inventory mismatch after pruning: expected %d, found %d", len(wanted), len(left))
	}
	return pruned, nil
}

func (r *Replicator) PruneLocalCache(maxBytes uint64) (kept, evicted int, bytes uint64, err error) {
	kept, evicted, bytes, err = r.ledger.preservedOf(r.config.Watch).prune(r.config.Watch, maxBytes)
	if trace.Replica.On() {
		trace.Replica.Event(context.Background(), "replica.prune_local_cache", trace.In(map[string]uint64{"max_bytes": maxBytes}),
			trace.Out(map[string]any{"kept": kept, "evicted": evicted, "bytes": bytes}), trace.Err(err))
	}
	return kept, evicted, bytes, err
}

func (r *Replicator) clearLocal(c *cell, keep bool, at Closed) {
	warn := func(what string, err error) {
		if err := outcome.Removed(err); err != nil {
			r.log.Warn(what, "cell", c.key.cell, "epoch", c.key.epoch, logline.Error(err))
		}
	}
	if keep {
		kept := sibling(c.dbPath, keptName(uint64(at.TXID), at.Sum))
		if err := os.Rename(c.dbPath, kept); err != nil {
			warn("preserve local snapshot failed", err)
		} else {
			warn("index preserved local snapshot failed", r.ledger.preservedOf(r.config.Watch).insert(kept))
		}
	}
	for _, suffix := range []string{"-wal", "-shm"} {
		warn("remove "+suffix, os.Remove(c.dbPath+suffix))
	}
	warn("remove l0 files", os.RemoveAll(c.metaPath))
	if !keep {
		warn("remove database", os.Remove(c.dbPath))
	}
	removeIfEmpty(filepath.Dir(c.dbPath))
}

const asideSuffix = ".old"

func (r *Replicator) clearFacets(room string) {
	if room == "" || room == "." || room == ".." || strings.ContainsRune(room, filepath.Separator) {
		return
	}
	folder := filepath.Join(r.config.Watch, filepath.FromSlash(place.Folder(room)))
	aside := folder + asideSuffix
	warn := func(err error) {
		r.log.Warn("the files of a room's old facets stay on the disk", "event", "facet_files_kept", "cell", room, logline.Error(err))
	}
	if err := os.RemoveAll(aside); err != nil {
		warn(err)
		return
	}
	if _, found, err := outcome.Get(outcome.File(os.Lstat(folder))); err != nil || !found {
		if err != nil {
			warn(err)
		}
		return
	}
	if err := r.putAside(room, folder, aside); err != nil {
		warn(err)
		return
	}
	r.ledger.preservedOf(r.config.Watch).forgetIn(folder)
	if err := os.RemoveAll(aside); err != nil {
		warn(err)
	}
}

func (r *Replicator) putAside(room, folder, aside string) error {
	r.closeGate.Lock()
	defer r.closeGate.Unlock()
	r.cellsMu.Lock()
	defer r.cellsMu.Unlock()
	inUse := func(key cellKey, how string) error {
		if place.IsBelow(key.cell, room) {
			return fmt.Errorf("%s %s", key, how)
		}
		return nil
	}
	for key := range r.cells {
		if err := inUse(key, "is open"); err != nil {
			return err
		}
	}
	for key := range r.turning {
		if err := inUse(key, "is opening or closing"); err != nil {
			return err
		}
	}
	r.stoppedMu.Lock()
	defer r.stoppedMu.Unlock()
	for key := range r.stopped {
		if err := inUse(key, "was not closed for certain"); err != nil {
			return err
		}
	}
	return os.Rename(folder, aside)
}

func removeIfEmpty(dir string) {
	_ = os.Remove(dir)
}
