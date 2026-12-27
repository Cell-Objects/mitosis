package takeover

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"

	facetplace "github.com/Cell-Objects/mitosis-go/go/internal/facets/place"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
	"github.com/Cell-Objects/mitosis-go/go/internal/replica/bundle"
)

func (r *Recoverer) declareBundleLoss(ctx context.Context, key string, located []bundle.Row, reason string) error {
	if r.declared.has(key) {
		return nil
	}
	type lostRow struct {
		Cell      string `json:"cell"`
		CellEpoch uint64 `json:"cell_epoch"`
		Txid      uint64 `json:"txid"`
	}
	lost := []lostRow{}
	for _, row := range located {
		lost = append(lost, lostRow{row.Cell, row.CellEpoch, row.TXID})
	}
	body, err := json.Marshal(struct {
		Session      string    `json:"session"`
		Bundle       string    `json:"bundle"`
		DeclaredAtMs uint64    `json:"declared_at_ms"`
		DeclaredBy   string    `json:"declared_by"`
		Reason       string    `json:"reason"`
		Rows         []lostRow `json:"rows"`
		Note         string    `json:"note"`
	}{r.Session, key, r.Clock.WallMs(), r.self.String(), reason, lost,
		"a retained bundle this session wrote could not be read back; an acknowledged row it carried that the per-cell layout does not cover is unrecovered"})
	if err == nil {
		err = r.Bucket.Put(ctx, besideBundle(r.Session, key)+".loss.json", body)
	}
	if err != nil {
		return fmt.Errorf("declare the unreadable bundle %s: %w", key, err)
	}
	if !r.declared.add(key) {
		return nil
	}
	r.Log.Warn("declared a retained bundle this session cannot read back",
		"bundle", key, "reason", reason, "rows", len(located))
	return nil
}

func besideBundle(session, key string) string {
	return fmt.Sprintf("log/%s.bundle-%s", session, key[strings.LastIndexByte(key, '/')+1:])
}

type damagedBundle struct {
	key    string
	body   []byte
	reason error
	lost   []bundle.Row
}

func (r *Recoverer) declareDamagedBundle(ctx context.Context, dead string, damaged damagedBundle) error {
	type lostRow struct {
		Cell      string `json:"cell"`
		CellEpoch uint64 `json:"cell_epoch"`
		Txid      uint64 `json:"txid"`
	}
	lost := make([]lostRow, len(damaged.lost))
	for at, row := range damaged.lost {
		lost[at] = lostRow{row.Cell, row.CellEpoch, row.TXID}
	}
	note := "a bundle of this dead session could not be read back, and does not say which rows it held; an acknowledged row in it that " +
		"neither a follower nor the per-cell layout has is unrecovered, and its cell opens at the row before"
	if len(lost) > 0 {
		note = "rows of a bundle of this dead session could not be read back; one of them that neither a follower nor the per-cell layout " +
			"has is unrecovered, and its cell opens at the row before"
	}
	beside := besideBundle(dead, damaged.key)
	body, err := json.Marshal(struct {
		Session      string    `json:"session"`
		Bundle       string    `json:"bundle"`
		DeclaredAtMs uint64    `json:"declared_at_ms"`
		DeclaredBy   string    `json:"declared_by"`
		Reason       string    `json:"reason"`
		Rows         []lostRow `json:"rows"`
		Kept         string    `json:"kept"`
		Note         string    `json:"note"`
	}{dead, damaged.key, r.Clock.WallMs(), r.self.String(), damaged.reason.Error(), lost, beside + ".damaged", note})
	if err == nil {
		err = r.Bucket.Put(ctx, beside+".damaged", damaged.body)
	}
	if err == nil {
		err = r.Bucket.Put(ctx, beside+".loss.json", body)
	}
	if err != nil {
		return fmt.Errorf("declare the unreadable bundle %s: %w", damaged.key, err)
	}
	var cells any = "not known: the list of the bundle is damaged"
	if len(lost) > 0 {
		names := make([]string, len(lost))
		for at, row := range lost {
			names[at] = row.Cell
		}
		slices.Sort(names)
		cells = slices.Compact(names)
	}
	r.Log.Error("a bundle of a dead node is damaged: its writes that no follower has are lost, and the other rooms open; its bytes are kept",
		"event", "nodelog_bundle_damaged", "dead", dead, "bundle", damaged.key, "reason", damaged.reason.Error(), "cells", cells,
		"record", beside+".loss.json", "kept", beside+".damaged")
	return nil
}

func (r *Recoverer) lostBelow(lost map[string]*loss, only cellSet) map[string][]string {
	withNew := r.Facets.RoomsWithNewFacets()
	below := map[string][]string{}
	for _, key := range slices.Sorted(maps.Keys(lost)) {
		held := map[string]bool{}
		for _, row := range lost[key].rows {
			held[facetplace.Room(row.Cell)] = true
		}
		unknown := len(held) == 0 || lost[key].partial
		if unknown {
			for cell := range only {
				held[facetplace.Room(cell)] = true
			}
		}
		for _, room := range withNew {
			if held[room] || unknown && only == nil {
				below[room] = append(below[room], key)
			}
		}
	}
	return below
}

func (r *Recoverer) keepFacets(ctx context.Context, held *claim, rooms []string, keep func(ctx context.Context, room string) error) error {
	return unordered(ctx, held, coverageConcurrency, rooms,
		func(ctx context.Context, room string) (string, error) { return room, keep(ctx, room) },
		func(room string, err error) error {
			if err != nil {
				return fmt.Errorf("keep the facets of %s after a loss: %w", room, err)
			}
			return nil
		})
}

func (r *Recoverer) keepAfterBundles(ctx context.Context, below map[string][]string) error {
	return r.keepFacets(ctx, nil, slices.Sorted(maps.Keys(below)), func(ctx context.Context, room string) error {
		r.mu.Lock()
		named := r.lostOf[room]
		r.mu.Unlock()
		all := slices.Compact(slices.Sorted(slices.Values(slices.Concat(named, below[room]))))
		if len(all) == len(named) {
			return nil
		}
		err := r.putLost(ctx, lostFile{Room: room, Session: r.Session, Bundles: all,
			Note: "bundles of this session were lost, and with them, perhaps, the list of this room's living facets: see log/<session>.bundle-<name>.loss.json. "})
		if err != nil {
			return err
		}
		r.mu.Lock()
		r.lostOf[room] = all
		r.mu.Unlock()
		return nil
	})
}

func (r *Recoverer) keepAfterLog(ctx context.Context, held *claim, loss *lossPass, cells []cellRows) error {
	rooms := map[string]bool{}
	for _, cell := range cells {
		if room := facetplace.Room(cell.cell); isNewFacet(cell.cell, cell.epoch) && !cell.covered && !loss.kept[room] {
			rooms[room] = true
		}
	}
	what := "the log of this session was lost, and with it"
	if loss.record == "" {
		what = "bundles of this session are damaged, and with them"
	}
	err := r.keepFacets(ctx, held, slices.Sorted(maps.Keys(rooms)), func(ctx context.Context, room string) error {
		return r.putLost(ctx, lostFile{Room: room, Session: loss.dead, Loss: loss.record, Bundles: loss.damaged,
			Note: what + ", perhaps, the newest list of this room's living facets; saves of facets were brought back. " +
				"If the session itself had put a file here, for lost bundles, this one has its place: see log/<session>.bundle-<name>.loss.json. "})
	})
	if err != nil {
		return err
	}
	maps.Copy(loss.kept, rooms)
	return nil
}

func isNewFacet(stream string, epoch uint64) bool {
	return facetplace.IsFacet(stream) && facetplace.Made(stream) == epoch
}

func (r *Recoverer) declaredBefore(ctx context.Context, held *claim, tails rows, epoch uint64) (bool, error) {
	isNew := false
	for key := range tails {
		isNew = isNew || isNewFacet(key.cell, key.epoch)
	}
	if !isNew {
		return false, nil
	}
	return r.onRecord(ctx, held, lossKey(held.dead, epoch))
}

func (r *Recoverer) onRecord(ctx context.Context, held *claim, key string) (bool, error) {
	return during(ctx, held, func(ctx context.Context) (bool, error) {
		_, found, err := outcome.Get(r.Bucket.Get(ctx, key))
		return found || err != nil, ctx.Err()
	})
}

type lostFile struct {
	Room         string   `json:"room"`
	Session      string   `json:"session"`
	Bundles      []string `json:"bundles,omitempty"`
	Loss         string   `json:"loss,omitempty"`
	DeclaredAtMs uint64   `json:"declared_at_ms"`
	DeclaredBy   string   `json:"declared_by"`
	Note         string   `json:"note"`
}

func (r *Recoverer) putLost(ctx context.Context, file lostFile) error {
	file.DeclaredAtMs, file.DeclaredBy = r.Clock.WallMs(), r.self.String()
	file.Note += "While this file is here, no facet of the room is removed because no list names it. Look at the facets beside it, then remove this file"
	body, err := json.Marshal(file)
	if err != nil {
		return err
	}
	key := facetplace.LostBy(file.Room, file.Session)
	if err := r.Bucket.Put(ctx, key, body); err != nil {
		return err
	}
	r.Log.Warn("nothing below a room is swept until somebody has looked: saves of it may be lost",
		"event", "facets_kept", "room", file.Room, "session", file.Session, "bundles", len(file.Bundles), "loss", file.Loss, "remove_after_a_look", key)
	return nil
}
