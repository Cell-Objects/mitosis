package explorer

import (
	"cmp"
	"context"
	"slices"
	"strings"
)

const (
	entriesTable  = "_cf_KV"
	alarmTable    = "_cf_ALARM"
	metadataTable = "_cf_METADATA"
	facetTable    = "_cf_FACET"
	oldFacetTable = "_cf_FACETS"
)

var hidden = map[string]bool{
	alarmTable: true, metadataTable: true, facetTable: true, oldFacetTable: true, "_litestream_seq": true, "_litestream_lock": true,
}

type TableKind string

const (
	EntriesTable TableKind = "entries"
	PlainTable   TableKind = "table"
	ViewTable    TableKind = "view"
)

type Table struct {
	Name string    `json:"name"`
	Kind TableKind `json:"kind"`
}

type table struct {
	name, kind string
	noRowid    bool
}

func (d *database) tables(ctx context.Context) (tables []table, cut bool, err error) {
	err = d.pragma(ctx, "table_list", "", func(scan func(...any) error) error {
		var t table
		var skip any
		if err := scan(&skip, &t.name, &t.kind, &skip, &t.noRowid, &skip); err != nil {
			return err
		}
		switch {
		case t.kind == "shadow", strings.HasPrefix(t.name, "sqlite_"):
		case len(t.name) > d.limits.Name:
			cut = true
		default:
			tables = append(tables, t)
		}
		return nil
	})
	return tables, cut, err
}

func shownTables(all []table, entries bool, most int) (shown []Table, cut bool) {
	shown = []Table{}
	for _, t := range all {
		kind := PlainTable
		switch {
		case hidden[t.name] || t.name == entriesTable && !entries:
			continue
		case t.name == entriesTable:
			kind = EntriesTable
		case t.kind == "view":
			kind = ViewTable
		}
		shown = append(shown, Table{t.name, kind})
	}
	slices.SortFunc(shown, func(a, b Table) int {
		first := func(t Table) int {
			if t.Kind == EntriesTable {
				return 0
			}
			return 1
		}
		return cmp.Or(first(a)-first(b), cmp.Compare(a.Name, b.Name))
	})
	return shown[:min(len(shown), most)], len(shown) > most
}
