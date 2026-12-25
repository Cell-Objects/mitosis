package deadnode

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/core/arith"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/bucket"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/place"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/records"
	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
	policy "github.com/Cell-Objects/mitosis-go/go/internal/policy/deadnode"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/parts"
	"github.com/Cell-Objects/mitosis-go/go/internal/trace"

	"golang.org/x/sync/errgroup"
)

const markerConcurrency = 64

type Holder interface {
	Hold(ctx context.Context, ttlMs int64) bool
}

type Clock interface {
	WallMs() uint64
	MonoMs() uint64
}

type Watch interface {
	Judge(lease records.NodeLease, nowMs uint64) uint64
}

type Options struct {
	Bucket     Bucket        `required:"the leases and markers of dead nodes"`
	Stamps     *place.Stamps `optional:"the writes name a run drawn for them"`
	Role       Holder        `required:"only one node of the fleet cleans up"`
	Clock      Clock         `required:"judges whether a lease has run out"`
	Watch      Watch         `required:"a peer is dead only by this node's own stopwatch (D70), never by comparing clocks"`
	Logger     *slog.Logger
	LeaseTTLMs uint64
}

type GC struct {
	o       Options
	swept   map[string]struct{}
	retries map[string]retry

	mu    sync.Mutex
	named map[string]uint64
}

type retry struct {
	generation string
	failures   uint32
	atMonoMs   uint64
}

func New(o Options) *GC {
	parts.Must(o)
	if o.Stamps == nil {
		o.Stamps = place.OwnStamps()
	}
	if o.Logger == nil {
		o.Logger = slog.Default()
	}
	return &GC{o: o, swept: map[string]struct{}{}, retries: map[string]retry{}}
}

func RoleTTLMs(tickMs uint64) uint64 { return min(arith.SatMulU64(tickMs, 3), math.MaxInt64) }

func (g *GC) RunElectedPass(ctx context.Context, tickMs uint64) (live map[string]struct{}, elected bool, err error) {
	ttlMs := RoleTTLMs(tickMs)
	if !g.o.Role.Hold(ctx, int64(ttlMs)) {
		if trace.Fleet.On() {
			trace.Fleet.Event(ctx, "fleet.deadnode.elected_pass", trace.Outcome("not_elected"), slog.Uint64("tick_ms", tickMs))
		}
		return nil, false, nil
	}
	ctx, span := trace.Fleet.Begin(ctx, "fleet.deadnode.elected_pass", slog.Uint64("tick_ms", tickMs), slog.Uint64("role_ttl_ms", ttlMs))
	if span.On() {
		defer func() {
			outcome := "elected"
			if !elected {
				outcome = "not_elected"
			}
			span.End(trace.Outcome(outcome), slog.Int("live", len(live)), trace.Err(cmp.Or(ctx.Err(), err)))
		}()
	}
	passCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	type passed struct {
		live map[string]struct{}
		err  error
	}
	done := make(chan passed, 1)
	go func() {
		observedMs := g.o.Clock.WallMs()
		dead, live, err := g.scan(passCtx, observedMs)
		if err == nil {
			g.collect(passCtx, dead, len(live), observedMs, tickMs)
		}
		done <- passed{live, err}
	}()

	renewal := time.NewTicker(time.Duration(min(max(ttlMs/3, 1), math.MaxInt64/uint64(time.Millisecond))) * time.Millisecond)
	defer renewal.Stop()
	for {
		select {
		case result := <-done:
			live, err, done = result.live, result.err, nil
			select {
			case <-renewal.C:
			default:
				return live, ctx.Err() == nil, err
			}
		case <-renewal.C:
		}
		if !g.o.Role.Hold(ctx, int64(ttlMs)) {
			if trace.Fleet.On() {
				trace.Fleet.Event(ctx, "fleet.deadnode.role_lost", slog.Bool("pass_finished", done == nil))
			}
			g.o.Logger.WarnContext(ctx, "waker role lost; cancelling dead-node GC")
			cancel()
			if done != nil {
				<-done
			}
			return nil, false, nil
		}
		if done == nil {
			return live, ctx.Err() == nil, err
		}
	}
}

func (g *GC) LiveNodes(ctx context.Context) (map[string]struct{}, error) {
	_, live, err := g.scan(ctx, g.o.Clock.WallMs())
	return live, err
}

type deadNode struct{ node, generation string }

func (g *GC) scan(ctx context.Context, nowMs uint64) (dead []deadNode, live map[string]struct{}, err error) {
	live = map[string]struct{}{}
	objects, err := g.o.Bucket.List(ctx, records.NodeLeasePrefix)
	if err != nil {
		if trace.Fleet.On() {
			trace.Fleet.Event(ctx, "fleet.deadnode.scan", trace.Outcome("list_failed"), slog.Uint64("now_ms", nowMs), trace.Err(err))
		}
		g.o.Logger.WarnContext(ctx, "dead-node scan list failed", logline.Error(err))
		return nil, nil, fmt.Errorf("list the node leases: %w", err)
	}
	for _, object := range objects {
		node, ok := records.NodeFromLeaseKey(object.Key)
		if !ok {
			continue
		}
		record, found, err := outcome.Get(g.readNode(ctx, object.Key))
		switch {
		case err != nil:
			result := "undecodable"
			if !errors.As(err, new(undecodable)) {
				result = "unreadable_as_live"
				live[node] = struct{}{}
			} else if !records.CapacityRecordIsRecent(arith.DivEuclidI64(object.ModifiedMs, 1000), nowMs, g.o.LeaseTTLMs) {
				g.reportDamaged(ctx, node, object, nowMs, err)
			}
			if trace.Fleet.On() {
				trace.Fleet.Event(ctx, "fleet.deadnode.scan.record", trace.Peer(node), trace.Outcome(result), trace.Err(err))
			}
			g.o.Logger.WarnContext(ctx, "dead-node scan read failed", "node", node, logline.Error(err))
		case !found:
		case record.isDead(node, nowMs):
			dead = append(dead, deadNode{node, record.generation})
		case record.node == node:
			live[node] = struct{}{}
		default:
			if trace.Fleet.On() {
				trace.Fleet.Event(ctx, "fleet.deadnode.scan.record", trace.Peer(node), trace.Outcome("names_another_node"),
					slog.String("record_node", record.node), slog.Uint64("expires_ms", record.expiresMs))
			}
		}
	}
	if trace.Fleet.On() {
		names := make([]string, len(dead))
		for i, d := range dead {
			names[i] = d.node
		}
		trace.Fleet.Event(ctx, "fleet.deadnode.scan", trace.Outcome("ok"), slog.Uint64("now_ms", nowMs),
			slog.Int("listed", len(objects)), slog.Int("live", len(live)), slog.Int("dead", len(dead)), slog.Any("dead_nodes", names))
	}
	return dead, live, nil
}

const damagedEvery = 60_000

func (g *GC) reportDamaged(ctx context.Context, node string, lease bucket.Meta, nowMs uint64, err error) {
	now := g.o.Clock.MonoMs()
	g.mu.Lock()
	last, seen := g.named[node]
	due := !seen || arith.SatSubU64(now, last) >= damagedEvery
	if due {
		if g.named == nil || len(g.named) > 1024 {
			g.named = map[string]uint64{}
		}
		g.named[node] = now
	}
	g.mu.Unlock()
	if !due {
		return
	}
	g.o.Logger.ErrorContext(ctx, "a node's lease does not decode, and nobody rewrites it: no node can take that node's cells, "+
		"and it cannot start again under its name. Restore the object. Deleting it frees both, and gives up the acknowledged "+
		"writes that only the log followers of its last session hold: without a lease nothing recovers that log. It also gives "+
		"up the writes that this node holds for others, 30 seconds later: a recovery that needs its place finds no lease of it, "+
		"and its silence decides (D57)",
		"event", "node_lease_undecodable", "node", node, "key", lease.Key,
		"unchanged_ms", arith.SatSubU64(nowMs, uint64(max(lease.ModifiedMs, 0))), logline.Error(err))
}

func (g *GC) collect(ctx context.Context, dead []deadNode, live int, observedMs, tickMs uint64) {
	if ctx.Err() != nil {
		return
	}
	isDead := func(node string) bool {
		return slices.ContainsFunc(dead, func(d deadNode) bool { return d.node == node })
	}
	for node := range g.swept {
		if !isDead(node) {
			delete(g.swept, node)
		}
	}
	for node := range g.retries {
		if !isDead(node) {
			delete(g.retries, node)
		}
	}
	g.sweepMarkers(ctx, dead, observedMs, tickMs)
	for _, d := range dead {
		if _, swept := g.swept[d.node]; !swept {
			continue
		}
		retired, err := g.retire(ctx, d.node, observedMs)
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			g.o.Logger.WarnContext(ctx, "dead-node lease retirement failed", "node", d.node, logline.Error(err))
		}
		if retired {
			delete(g.swept, d.node)
		}
	}
	if trace.Fleet.On() {
		trace.Fleet.Event(ctx, "fleet.deadnode.pass", slog.Uint64("observed_ms", observedMs), slog.Int("live", live),
			slog.Int("dead", len(dead)), slog.Int("swept_waiting_retirement", len(g.swept)), slog.Int("retrying", len(g.retries)))
	}
}

func (g *GC) sweepMarkers(ctx context.Context, dead []deadNode, observedMs, tickMs uint64) {
	markers, listed := g.markers(ctx, dead)
	for _, d := range dead {
		if _, swept := g.swept[d.node]; swept {
			continue
		}
		if d.generation != "" {
			keys, wanted := markers[d.node]
			if !listed || !wanted || !g.sweep(ctx, d, keys, observedMs, tickMs) {
				continue
			}
		}
		delete(g.retries, d.node)
		g.swept[d.node] = struct{}{}
	}
}

func (g *GC) markers(ctx context.Context, dead []deadNode) (markers map[string][]string, ok bool) {
	now := g.o.Clock.MonoMs()
	markers = map[string][]string{}
	for _, d := range dead {
		_, swept := g.swept[d.node]
		waiting, failed := g.retries[d.node]
		if swept || d.generation == "" || failed && waiting.generation == d.generation && waiting.atMonoMs > now {
			continue
		}
		markers[d.node] = nil
	}
	if len(markers) == 0 {
		if trace.Fleet.On() && len(dead) > 0 {
			g.traceMarkers(ctx, now, len(dead), markers, 0, nil)
		}
		return markers, true
	}
	objects, err := g.o.Bucket.List(ctx, "node-cells/")
	if err != nil {
		if trace.Fleet.On() {
			g.traceMarkers(ctx, now, len(dead), markers, 0, err)
		}
		g.o.Logger.WarnContext(ctx, "dead-node marker scan failed", "nodes", len(markers), logline.Error(err))
		return nil, false
	}
	for _, object := range objects {
		node, _, ok := policy.ParseMarkerKey(object.Key)
		if keys, wanted := markers[node]; ok && wanted {
			markers[node] = append(keys, object.Key)
		}
	}
	if trace.Fleet.On() {
		g.traceMarkers(ctx, now, len(dead), markers, len(objects), nil)
	}
	return markers, true
}

type traceRetry struct {
	Node     string `json:"node"`
	Failures uint32 `json:"failures"`
	AtMonoMs uint64 `json:"at_mono_ms"`
}

func (g *GC) traceMarkers(ctx context.Context, nowMono uint64, dead int, markers map[string][]string, listed int, err error) {
	wanted := make(map[string]int, len(markers))
	for node, keys := range markers {
		wanted[node] = len(keys)
	}
	retries := make([]traceRetry, 0, len(g.retries))
	for node, r := range g.retries {
		retries = append(retries, traceRetry{Node: node, Failures: r.failures, AtMonoMs: r.atMonoMs})
	}
	slices.SortFunc(retries, func(a, b traceRetry) int { return strings.Compare(a.Node, b.Node) })
	outcome := "listed"
	if err != nil {
		outcome = "list_failed"
	}
	trace.Fleet.Event(ctx, "fleet.deadnode.markers", trace.Outcome(outcome), slog.Uint64("now_mono_ms", nowMono),
		slog.Int("dead", dead), slog.Int("listed", listed), slog.Any("wanted", wanted), slog.Any("retries", retries), trace.Err(err))
}

func (g *GC) sweep(ctx context.Context, d deadNode, keys []string, observedMs, tickMs uint64) bool {
	failures := 0
	for batch := range slices.Chunk(keys, markerConcurrency) {
		if dead, err := g.stillDead(ctx, d.node, observedMs); err != nil || !dead {
			if trace.Fleet.On() {
				trace.Fleet.Event(ctx, "fleet.deadnode.sweep.stopped", trace.Peer(d.node), slog.Bool("still_dead", dead),
					slog.Uint64("observed_ms", observedMs), trace.Err(err))
			}
			g.o.Logger.WarnContext(ctx, "dead-node marker GC stopped: the node is not known to be dead", "node", d.node, logline.Error(err))
			failures++
			break
		}
		errs := make([]error, len(batch))
		var group errgroup.Group
		for i, key := range batch {
			group.Go(func() error {
				errs[i] = g.o.Bucket.Delete(ctx, key)
				return nil
			})
		}
		_ = group.Wait()
		for _, err := range errs {
			if err == nil {
				continue
			}
			if failures == 0 {
				g.o.Logger.WarnContext(ctx, "dead-node marker delete failed", "node", d.node, logline.Error(err))
			}
			failures++
		}
	}
	if ctx.Err() != nil {
		return false
	}
	g.o.Logger.InfoContext(ctx, "dead-node marker GC complete", "event", "dead_node_reconciliation",
		"node", d.node, "markers", len(keys), "failures", failures, "complete", failures == 0)
	if failures == 0 {
		if trace.Fleet.On() {
			trace.Fleet.Event(ctx, "fleet.deadnode.sweep", trace.Peer(d.node), trace.Outcome("complete"), slog.Int("markers", len(keys)))
		}
		return true
	}
	next := retry{generation: d.generation, failures: 1}
	if last, ok := g.retries[d.node]; ok && last.generation == d.generation {
		next.failures = max(last.failures, last.failures+1)
	}
	next.atMonoMs = arith.SatAddU64(g.o.Clock.MonoMs(), policy.RetryDelayMs(tickMs, next.failures))
	g.retries[d.node] = next
	if trace.Fleet.On() {
		trace.Fleet.Event(ctx, "fleet.deadnode.sweep", trace.Peer(d.node), trace.Outcome("incomplete"), slog.Int("markers", len(keys)),
			slog.Int("failures", failures), slog.Uint64("retry_failures", uint64(next.failures)),
			slog.Uint64("retry_at_mono_ms", next.atMonoMs))
	}
	return false
}

func (g *GC) stillDead(ctx context.Context, node string, observedMs uint64) (bool, error) {
	record, found, err := outcome.Get(g.readNode(ctx, records.NodeLeaseKey(node)))
	if err != nil {
		return false, err
	}
	return !found || record.isDead(node, observedMs), nil
}

func (g *GC) retire(ctx context.Context, node string, observedMs uint64) (gone bool, err error) {
	key := records.NodeLeaseKey(node)
	record, found, err := outcome.Get(g.readNode(ctx, key))
	var why string
	if trace.Fleet.On() {
		defer func() {
			trace.Fleet.Event(ctx, "fleet.deadnode.retire", trace.Peer(node), trace.Outcome(why), slog.Bool("gone", gone),
				slog.Uint64("observed_ms", observedMs), slog.String("record_node", record.node),
				slog.Uint64("expires_ms", record.expiresMs), slog.Bool("folded", record.folded),
				slog.String("log_state", record.logState), trace.Err(err))
		}()
	}
	switch {
	case err != nil:
		why = "read_failed"
		return false, err
	case !found:
		why = "absent"
		return true, nil
	case !record.isDead(node, observedMs):
		why = "alive"
		return false, nil
	case record.folded && (record.logState != "sealed" || record.expiresMs == 0):
		why = "kept_folded"
		return false, nil
	}
	var tombstone string
	switch fenced := g.o.Bucket.PutCAS(ctx, key, record.tombstone(g.o.Stamps.Next()), bucket.IfToken(record.token)).(type) {
	case outcome.Rejected:
		why = "fence_rejected"
		return false, nil
	case outcome.NotApplied, outcome.Ambiguous:
		why = "fence_undecided"
		return false, outcome.WriteErr(fenced)
	case outcome.Applied:
		tombstone = fenced.Token
	}
	if record.folded {
		why = "tombstoned_kept"
		return false, nil
	}
	now, found, err := outcome.Get(g.readNode(ctx, key))
	switch {
	case err != nil:
		why = "read_back_failed"
		return false, err
	case !found:
		why = "gone_after_fence"
		return true, nil
	case now.token != tombstone || !now.isDead(node, observedMs):
		why = "replaced_after_fence"
		return false, nil
	}
	if err := g.o.Bucket.Delete(ctx, key); err != nil {
		why = "delete_failed"
		return false, err
	}
	why = "deleted"
	return true, nil
}
