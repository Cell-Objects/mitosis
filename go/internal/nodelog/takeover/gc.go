package takeover

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	facetplace "github.com/Cell-Objects/mitosis-go/go/internal/facets/place"
	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
	"github.com/Cell-Objects/mitosis-go/go/internal/logtier"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
	"github.com/Cell-Objects/mitosis-go/go/internal/replica/bundle"
	"github.com/Cell-Objects/mitosis-go/go/internal/trace"
)

const (
	bundlePage       = 512
	bundlePassBudget = 2 * time.Second
	sweptTogether    = 16
)

func (r *Recoverer) SweepDeadLeaders(ctx context.Context) (err error) {
	ctx, sp := span(ctx, "nodelog.takeover.sweep_dead_leaders", slog.String("node", r.Node))
	defer func() { sp.End(trace.Err(err)) }()
	now := r.Clock.WallMs()
	leases, err := r.Bucket.List(ctx, "nodes/")
	if err != nil {
		return err
	}
	var silent []string
	for _, object := range leases {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		name, ok := strings.CutPrefix(object.Key, "nodes/")
		node, isLease := strings.CutSuffix(name, ".json")
		if !ok || !isLease || strings.Contains(node, "/") || node == r.Node {
			continue
		}
		record, found, err := outcome.Get(r.Records.Read(ctx, node))
		if err != nil {
			r.unreadable(object.Key, "if that node is dead, nobody recovers its log meanwhile", err)
			continue
		}
		if !found || r.expires(record.Lease) > now {
			continue
		}
		session := node + "/" + record.Lease.Generation
		if record.Log.State != logtier.LogStateSealed {
			r.Log.Info("eager recovery: dead session with an open log", "session", session)
			err := r.recoverAs(ctx, session, sweeping)
			refused, paused := (*refusal)(nil), (*pausedError)(nil)
			switch {
			case errors.Is(err, errBusy), errors.As(err, &refused) && refused.worthWatching():
				silent = append(silent, session)
			case errors.As(err, &paused):
				r.Log.Info("a recovery is left to other nodes for a while", "session", session, "for_ms", paused.left.Milliseconds(), "why", paused.why)
			case err != nil:
				r.Log.Warn("eager node-log recovery failed", "session", session, logline.Error(err))
			}
			continue
		}
		if r.swept.has(session) {
			continue
		}
		if err := r.gcSealedSession(ctx, session); err != nil {
			r.Log.Warn("sealed-session GC failed", "session", session, logline.Error(err))
			continue
		}
		r.swept.add(session)
	}
	slots := make(chan struct{}, sweptTogether)
	var watched sync.WaitGroup
	for _, session := range silent {
		slots <- struct{}{}
		watched.Go(func() {
			defer func() { <-slots }()
			if err := r.recoverAs(ctx, session, watching); err != nil && !errors.Is(err, errBusy) {
				r.Log.Warn("eager node-log recovery failed", "session", session, logline.Error(err))
			}
		})
	}
	watched.Wait()
	return ctx.Err()
}

func (r *Recoverer) gcSealedSession(ctx context.Context, session string) error {
	prefix := "log/" + session + "/"
	listed, err := r.Bucket.List(ctx, prefix)
	if err != nil {
		return err
	}
	var keys []string
	for _, object := range listed {
		if name, ok := strings.CutPrefix(object.Key, prefix); ok && recoveryObject(name) {
			keys = append(keys, object.Key)
		}
	}
	return r.deleteAll(ctx, session, keys)
}

func (r *Recoverer) GCBundles(ctx context.Context) (err error) {
	ctx, sp := span(ctx, "nodelog.takeover.gc_bundles", slog.String("session", r.Session))
	defer func() { sp.End(trace.Err(err)) }()
	if err := r.gcTurn.lock(ctx); err != nil {
		return err
	}
	defer r.gcTurn.unlock()
	started := r.Clock.Now()
	page, more, err := r.Bucket.ListPage(ctx, "log/"+r.Session+"/bundle/", r.gcAfter, bundlePage)
	if err != nil {
		return err
	}
	covered := map[cellEpoch]uint64{}
	deletable := map[string]int{}
	var keys []string
	for at, object := range page {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if at > 0 && r.Clock.Now()-started > bundlePassBudget {
			more = true
			break
		}
		r.gcAfter = object.Key
		located, known := r.Bundles.Rows(object.Key)
		if !known {
			body, found, err := outcome.Get(r.Bucket.Get(ctx, object.Key))
			if err == nil && !found {
				continue
			}
			if err == nil {
				located, err = bundle.DecodeRows(body)
			}
			if err != nil {
				r.unreadable(object.Key, "the bundle stays", err)
				continue
			}
		}
		if logtier.BundleDeletable(r.coverage(ctx, covered, located)) {
			keys = append(keys, object.Key)
			deletable[object.Key] = len(located)
		}
	}
	if !more {
		r.gcAfter = ""
	}
	if len(keys) == 0 {
		return nil
	}
	gone := r.Bucket.DeleteMany(ctx, keys)
	if len(gone) == 0 {
		return nil
	}
	r.Bundles.Remove(gone)
	count := 0
	for _, key := range gone {
		count += deletable[key]
	}
	r.Log.Info("bundle GC: drained bundles deleted in one batch", "bundles", len(gone), "rows", count)
	return nil
}

type cellEpoch struct {
	cell  string
	epoch uint64
}

func (r *Recoverer) coverage(ctx context.Context, covered map[cellEpoch]uint64, located []bundle.Row) func(func(txid, through uint64) bool) {
	return func(yield func(uint64, uint64) bool) {
		for _, row := range located {
			cell := cellEpoch{row.Cell, row.CellEpoch}
			through, known := covered[cell]
			if !known || through < row.TXID {
				through = max(through, r.Cells.CoveredTxid(ctx, row.Cell, row.CellEpoch, row.TXID))
				covered[cell] = through
			}
			if !yield(row.TXID, through) {
				return
			}
		}
	}
}

const coverageConcurrency = 16

type retained struct {
	key    string
	rows   []bundle.Row
	body   []byte
	broken error
}

type loss struct {
	reason  string
	rows    []bundle.Row
	partial bool
}

func (r *Recoverer) BundlesCovered(ctx context.Context) (bool, error) {
	uncovered, err := r.uncoveredRows(ctx, nil)
	return err == nil && len(uncovered) == 0, err
}

func (r *Recoverer) uncoveredRows(ctx context.Context, only cellSet) (rows, error) {
	candidates, err := r.scanCandidates(ctx, only)
	if err != nil {
		return nil, err
	}
	read := func(ctx context.Context, key string) ([]byte, bool, error) {
		body, found, err := outcome.Get(r.Bucket.Get(ctx, key))
		if err != nil {
			return nil, false, fmt.Errorf("read retained bundle %s for the uncovered-row scan: %w", key, err)
		}
		return body, found, nil
	}
	var bundles []retained
	lost := map[string]*loss{}
	err = unordered(ctx, nil, coverageConcurrency, candidates,
		func(ctx context.Context, candidate RetainedBundle) (*retained, error) {
			if candidate.Rows != nil {
				return &retained{key: candidate.Key, rows: candidate.Rows}, nil
			}
			body, found, err := read(ctx, candidate.Key)
			if err != nil || !found {
				return nil, err
			}
			located, err := bundle.DecodeRows(body)
			if err == nil {
				err = bundle.NamesAll(body, located)
			}
			return &retained{candidate.Key, located, body, err}, nil
		},
		func(one *retained, err error) error {
			if err != nil || one == nil {
				return err
			}
			if one.broken != nil {
				lost[one.key] = &loss{reason: one.broken.Error(), partial: true}
			}
			if len(one.rows) > 0 {
				bundles = append(bundles, *one)
			}
			return nil
		})
	if err != nil {
		return nil, err
	}

	needed := map[cellEpoch]uint64{}
	for _, one := range bundles {
		for _, row := range one.rows {
			if only.has(row.Cell) && facetplace.Check(row.Cell) == nil {
				cell := cellEpoch{row.Cell, row.CellEpoch}
				needed[cell] = max(needed[cell], row.TXID)
			}
		}
	}
	covered, err := r.lookUpCoverage(ctx, needed)
	if err != nil {
		return nil, err
	}

	uncovered := rows{}
	for _, one := range bundles {
		for _, row := range one.rows {
			if !only.has(row.Cell) {
				continue
			}
			through := covered[cellEpoch{row.Cell, row.CellEpoch}]
			if logtier.BundleDeletable(func(yield func(uint64, uint64) bool) { yield(row.TXID, through) }) {
				continue
			}
			if one.body == nil {
				body, found, err := read(ctx, one.key)
				if err != nil {
					return nil, err
				}
				if !found {
					continue
				}
				one.body = body
			}
			data, err := rowOf(one.body, row)
			if err != nil {
				if lost[one.key] == nil {
					lost[one.key] = &loss{reason: err.Error()}
				}
				lost[one.key].rows = append(lost[one.key].rows, row)
				continue
			}
			key := rowKey{row.Cell, row.CellEpoch, row.TXID}
			if _, ok := uncovered[key]; !ok {
				uncovered[key] = data
			}
		}
	}
	for key, what := range lost {
		if err := r.declareBundleLoss(ctx, key, what.rows, what.reason); err != nil {
			return nil, err
		}
	}
	if len(lost) > 0 {
		if err := r.keepAfterBundles(ctx, r.lostBelow(lost, only)); err != nil {
			return nil, err
		}
	}
	return uncovered, nil
}

func (r *Recoverer) scanCandidates(ctx context.Context, only cellSet) ([]RetainedBundle, error) {
	if only != nil {
		byKey := map[string]RetainedBundle{}
		for cell := range only {
			for _, one := range r.Bundles.BundlesFor(cell) {
				byKey[one.Key] = one
			}
		}
		var candidates []RetainedBundle
		for _, key := range slices.Sorted(maps.Keys(byKey)) {
			candidates = append(candidates, byKey[key])
		}
		return candidates, nil
	}
	listed, err := r.Bucket.List(ctx, "log/"+r.Session+"/bundle/")
	if err != nil {
		return nil, err
	}
	candidates := make([]RetainedBundle, len(listed))
	for at, object := range listed {
		candidates[at].Key = object.Key
		if located, found := r.Bundles.Rows(object.Key); found {
			candidates[at].Rows = append([]bundle.Row{}, located...)
		}
	}
	return candidates, nil
}

func (r *Recoverer) lookUpCoverage(ctx context.Context, needed map[cellEpoch]uint64) (map[cellEpoch]uint64, error) {
	type answer struct {
		cellEpoch
		through uint64
	}
	cells := make([]cellEpoch, 0, len(needed))
	for cell := range maps.Keys(needed) {
		cells = append(cells, cell)
	}
	covered := map[cellEpoch]uint64{}
	err := unordered(ctx, nil, coverageConcurrency, cells,
		func(ctx context.Context, cell cellEpoch) (answer, error) {
			return answer{cell, r.Cells.CoveredTxid(ctx, cell.cell, cell.epoch, needed[cell])}, nil
		},
		func(got answer, _ error) error {
			covered[got.cellEpoch] = got.through
			return nil
		})
	return covered, err
}
