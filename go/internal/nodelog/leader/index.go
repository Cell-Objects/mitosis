package leader

import (
	"maps"
	"slices"
	"sync"

	"github.com/Cell-Objects/mitosis-go/go/internal/replica/bundle"
	"github.com/Cell-Objects/mitosis-go/go/internal/replica/client"
)

const indexedBundles = 512

type BundleIndex struct {
	mu      sync.Mutex
	bundles map[string]*indexed
	byCell  map[string]map[string]bool
	recent  []string
	evicted map[cellEpoch]uint64
}

type cellEpoch struct {
	cell  string
	epoch uint64
}

type indexed struct {
	cells map[string]bool
	rows  []bundle.Row
}

type CellBundle struct {
	Key  string
	Rows []bundle.Row
}

func newBundleIndex() *BundleIndex {
	return &BundleIndex{
		bundles: map[string]*indexed{},
		byCell:  map[string]map[string]bool{},
		evicted: map[cellEpoch]uint64{},
	}
}

func (x *BundleIndex) insert(key string, rows []bundle.Row) {
	x.mu.Lock()
	defer x.mu.Unlock()
	entry := &indexed{cells: map[string]bool{}, rows: append([]bundle.Row{}, rows...)}
	for _, row := range rows {
		entry.cells[row.Cell] = true
		if x.byCell[row.Cell] == nil {
			x.byCell[row.Cell] = map[string]bool{}
		}
		x.byCell[row.Cell][key] = true
	}
	x.recent = append(x.recent, key)
	x.bundles[key] = entry
	for len(x.recent) > indexedBundles {
		oldest := x.bundles[x.recent[0]]
		x.recent = slices.Delete(x.recent, 0, 1)
		for _, row := range oldest.rows {
			at := cellEpoch{row.Cell, row.CellEpoch}
			x.evicted[at] = max(x.evicted[at], row.TXID)
		}
		oldest.rows = nil
	}
}

func (x *BundleIndex) Rows(key string) (rows []bundle.Row, found bool) {
	x.mu.Lock()
	defer x.mu.Unlock()
	if entry := x.bundles[key]; entry != nil {
		rows = entry.rows
	}
	return rows, rows != nil
}

func (x *BundleIndex) BundlesFor(cell string) []CellBundle {
	x.mu.Lock()
	defer x.mu.Unlock()
	var out []CellBundle
	for _, key := range slices.Sorted(maps.Keys(x.byCell[cell])) {
		out = append(out, CellBundle{Key: key, Rows: x.bundles[key].rows})
	}
	return out
}

func (x *BundleIndex) cellRows(cell string, epoch uint64) (located []client.LocatedRow, dropped []string, droppedThrough uint64, anyDropped bool) {
	x.mu.Lock()
	defer x.mu.Unlock()
	for _, key := range slices.Sorted(maps.Keys(x.byCell[cell])) {
		rows := x.bundles[key].rows
		if rows == nil {
			dropped = append(dropped, key)
			continue
		}
		located = appendLocated(located, key, rows, cell, epoch)
	}
	droppedThrough, anyDropped = x.evicted[cellEpoch{cell, epoch}]
	return located, dropped, droppedThrough, anyDropped
}

func appendLocated(out []client.LocatedRow, source string, rows []bundle.Row, cell string, epoch uint64) []client.LocatedRow {
	for _, row := range rows {
		if row.Cell == cell && row.CellEpoch == epoch {
			out = append(out, client.LocatedRow{Source: source, Row: row})
		}
	}
	return out
}

func (x *BundleIndex) Remove(keys []string) {
	x.mu.Lock()
	defer x.mu.Unlock()
	removed := map[string]bool{}
	for _, key := range keys {
		removed[key] = true
		entry := x.bundles[key]
		if entry == nil {
			continue
		}
		delete(x.bundles, key)
		for cell := range entry.cells {
			delete(x.byCell[cell], key)
			if len(x.byCell[cell]) == 0 {
				delete(x.byCell, cell)
			}
		}
	}
	x.recent = slices.DeleteFunc(x.recent, func(key string) bool { return removed[key] })
}
