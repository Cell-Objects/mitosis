package capacity

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync"

	"github.com/Cell-Objects/mitosis-go/go/internal/core/arith"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/coretypes"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/bucket"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/place"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/records"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/stopwatch"
	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/parts"
	"github.com/Cell-Objects/mitosis-go/go/internal/trace"

	"golang.org/x/sync/errgroup"
)

const readConcurrency = 16

const previousIntervals = 3

type Bucket interface {
	Lookup(ctx context.Context, key string) outcome.Read[[]byte]
	PutCAS(ctx context.Context, key string, body []byte, condition bucket.Precondition) outcome.Write
	List(ctx context.Context, prefix string) ([]bucket.Meta, error)
}

type Options struct {
	Bucket     Bucket        `required:"reads the leases of the fleet"`
	Stamps     *place.Stamps `optional:"the writes name a run drawn for them"`
	WallMs     func() uint64 `required:"judges how old a sample is"`
	LeaseTTLMs uint64
	SampleMs   uint64
	Logger     *slog.Logger
	Watches    func(ttlMs uint64) *stopwatch.Watch `required:"judges other nodes' refresh claims and sampled peers by this node's stopwatch; stopwatch.AsWritten for the comparison with the Rust reference"`
	Leases     *stopwatch.Watch                    `required:"judges a fresh scan's peers by the node's one lease Watch; stopwatch.AsWritten for the comparison with the Rust reference"`
}

type Reader struct {
	o               Options
	claims, samples *stopwatch.Watch

	mu          sync.Mutex
	reported    map[string]uint64
	observedMs  uint64
	undecodable struct {
		token   string
		firstMs uint64
	}
}

func New(o Options) *Reader {
	parts.Must(o)
	if o.Stamps == nil {
		o.Stamps = place.OwnStamps()
	}
	if o.Logger == nil {
		o.Logger = slog.Default()
	}
	r := &Reader{o: o, reported: map[string]uint64{}}
	r.claims, r.samples = o.Watches(records.CapacityClaimMs(o.SampleMs)), o.Watches(o.LeaseTTLMs)
	return r
}

func (r *Reader) claimExpires(claim records.CapacityRefreshing, nowMs uint64) uint64 {
	if r.claims.Written() {
		return claim.ExpiresMs
	}
	return r.claims.Expiry(stopwatch.Record{Key: records.CapacitySampleKey,
		Version: stopwatch.HolderVersion("", claim.Writer, claim.ExpiresMs), ExpiresMs: claim.ExpiresMs, HoldMs: claim.HoldMs}, nowMs)
}

const reportEvery = 60_000

func (r *Reader) due(what string) bool {
	now := r.o.WallMs()
	r.mu.Lock()
	defer r.mu.Unlock()
	if last, ok := r.reported[what]; ok && now-min(now, last) < reportEvery {
		return false
	}
	if len(r.reported) > 1024 {
		clear(r.reported)
	}
	r.reported[what] = now
	return true
}

func (r *Reader) reportUnreadable(ctx context.Context, unreadable []error) {
	for _, err := range unreadable {
		if r.due(err.Error()) {
			r.o.Logger.WarnContext(ctx, "a node lease that does not decode was left out of the fleet sample",
				"event", "fleet_sample_lease_unreadable", logline.Error(err))
		}
	}
}

func (r *Reader) Peers(ctx context.Context) (peers []coretypes.CapacityPeer, err error) {
	ctx, span := trace.Fleet.Begin(ctx, "fleet.capacity.peers")
	if span.On() {
		defer func() { span.End(slog.Int("peers", len(peers)), trace.Err(err)) }()
	}
	leases, _, err := r.scan(ctx)
	if err != nil {
		return nil, err
	}
	peers, unreadable := records.CapacitySample{Leases: leases}.JudgedPeers(r.scanned(r.o.WallMs()))
	r.reportUnreadable(ctx, unreadable)
	return peers, nil
}

func (r *Reader) Alive(ctx context.Context) ([]records.NodeLease, error) {
	bodies, _, err := r.scan(ctx)
	if err != nil {
		return nil, err
	}
	var alive []records.NodeLease
	for _, body := range bodies {
		lease, err := records.DecodeNodeLease(body)
		if err != nil {
			return nil, err
		}
		if r.o.Leases.Sight(lease.Node, stopwatch.VersionOf(lease)) > 0 {
			alive = append(alive, lease)
		}
	}
	return alive, nil
}

func (r *Reader) scanned(nowMs uint64) func(records.NodeLease) uint64 {
	if r.o.Leases.Written() {
		return nil
	}
	return func(lease records.NodeLease) uint64 { return r.o.Leases.Until(stopwatch.LeaseRecord(lease), nowMs) }
}

func (r *Reader) scan(ctx context.Context) (leases []json.RawMessage, leftOut int, err error) {
	now := r.o.WallMs()
	objects, err := r.o.Bucket.List(ctx, records.NodeLeasePrefix)
	if err != nil {
		if trace.Fleet.On() {
			trace.Fleet.Event(ctx, "fleet.capacity.scan", slog.Uint64("now_ms", now), trace.Outcome("list_failed"), trace.Err(err))
		}
		return nil, 0, err
	}
	newest := int64(0)
	for _, object := range objects {
		newest = max(newest, object.ModifiedMs)
	}
	recentAt := now
	if !records.CapacityRecordIsRecent(newest/1000, now, r.o.LeaseTTLMs) {
		recentAt = uint64(newest)
	}
	var keys []string
	var tooOld []traceOldLease
	for _, object := range objects {
		seconds := arith.DivEuclidI64(object.ModifiedMs, 1000)
		if !records.CapacityRecordIsRecent(seconds, recentAt, r.o.LeaseTTLMs) {
			if trace.Fleet.On() {
				tooOld = append(tooOld, traceOldLease{Key: object.Key, ModifiedMs: object.ModifiedMs})
			}
			continue
		}
		if _, ok := records.NodeFromLeaseKey(object.Key); ok {
			keys = append(keys, object.Key)
		}
	}
	found := make([]json.RawMessage, len(keys))
	bad := make([]error, len(keys))
	group, groupCtx := errgroup.WithContext(ctx)
	group.SetLimit(readConcurrency)
	for i, key := range keys {
		group.Go(func() error {
			switch read := r.o.Bucket.Lookup(groupCtx, key).(type) {
			case outcome.Found[[]byte]:
				raw, err := records.DecodeRawLease(read.Value)
				if err == nil {
					_, err = records.DecodeNodeLease(raw)
				}
				if err != nil {
					bad[i] = fmt.Errorf("decode %s: %w", key, err)
					return nil
				}
				found[i] = raw
				return nil
			case outcome.Absent[[]byte]:
				return nil
			case outcome.Failed[[]byte]:
				return read.Err
			default:
				return outcome.ErrNoOutcome
			}
		})
	}
	if err := group.Wait(); err != nil {
		if trace.Fleet.On() {
			r.traceScan(ctx, now, len(objects), tooOld, len(keys), 0, 0, err)
		}
		return nil, 0, err
	}
	var unreadable []error
	for i, lease := range found {
		switch {
		case lease != nil:
			leases = append(leases, lease)
		case bad[i] != nil:
			unreadable = append(unreadable, bad[i])
		}
	}
	r.reportUnreadable(ctx, unreadable)
	if trace.Fleet.On() {
		r.traceScan(ctx, now, len(objects), tooOld, len(keys), len(leases), len(unreadable), nil)
	}
	return leases, len(unreadable), nil
}

type traceOldLease struct {
	Key        string `json:"key"`
	ModifiedMs int64  `json:"modified_ms"`
}

func (r *Reader) traceScan(ctx context.Context, now uint64, listed int, tooOld []traceOldLease, read, found, unreadable int, err error) {
	result := "ok"
	if err != nil {
		result = "read_failed"
	}
	trace.Fleet.Event(ctx, "fleet.capacity.scan", trace.Outcome(result), slog.Uint64("now_ms", now),
		slog.Uint64("lease_ttl_ms", r.o.LeaseTTLMs), slog.Int("listed", listed), slog.Int("skipped_too_old", len(tooOld)),
		slog.Int("skipped_not_a_lease", listed-len(tooOld)-read), slog.Int("read", read),
		slog.Int("absent", read-found-unreadable), slog.Int("unreadable", unreadable), slog.Int("leases", found),
		slog.Any("too_old", tooOld), trace.Err(err))
}

type View struct {
	TakenMs uint64
	Peers   []coretypes.CapacityPeer
	LeftOut int
	NoCells []string
}

var (
	errClaimedByOther  = errors.New("another node claimed the fleet sample refresh")
	errBeingRefreshed  = errors.New("the fleet sample is being refreshed")
	errClaimExpired    = errors.New("the fleet sample refresh claim expired")
	errClaimReplaced   = errors.New("the fleet sample refresh claim was replaced")
	errSampleExpired   = errors.New("the fleet sample expired during refresh")
	errNoLeases        = errors.New("the fleet sample scan found no live node lease")
	errSampleIntervals = errors.New("the fleet sample interval must be positive")
)

func (r *Reader) Shared(ctx context.Context) (view View, err error) {
	ctx, span := trace.Fleet.Begin(ctx, "fleet.capacity.shared", slog.Uint64("sample_ms", r.o.SampleMs))
	if span.On() {
		defer func() {
			span.End(slog.Uint64("taken_ms", view.TakenMs), slog.Int("peers", len(view.Peers)), trace.Err(err))
		}()
	}
	if r.o.SampleMs == 0 {
		return View{}, errSampleIntervals
	}
	for range 2 {
		view, err := r.readOrRefresh(ctx)
		if !errors.Is(err, errClaimedByOther) {
			return view, err
		}
	}
	return View{}, errClaimedByOther
}

func (r *Reader) readOrRefresh(ctx context.Context) (View, error) {
	record, token, _, err := outcome.GetVersion(r.load(ctx))
	now := r.o.WallMs()
	var garbled *undecodableRecord
	switch {
	case errors.As(err, &garbled) && r.abandoned(ctx, garbled, now):
		if trace.Fleet.On() {
			r.traceDecide(ctx, "undecodable_replaced", now, nil, 0, r.o.SampleMs)
		}
		return r.refresh(ctx, now, bucket.IfToken(garbled.token), nil, garbled)
	case err != nil:
		if trace.Fleet.On() {
			trace.Fleet.Event(ctx, "fleet.capacity.sample.decide", trace.Outcome("load_failed"), trace.Err(err))
		}
		return View{}, err
	}
	condition := bucket.IfAbsent()
	var previous *records.CapacitySample
	switch record := record.(type) {
	case records.CapacityReady:
		if youngerThan(record.Sample, now, r.o.SampleMs) {
			if trace.Fleet.On() {
				r.traceDecide(ctx, "fresh_served", now, &record.Sample, 0, r.o.SampleMs)
			}
			return r.viewOf(ctx, record.Sample)
		}
		if trace.Fleet.On() {
			r.traceDecide(ctx, "stale_refresh", now, &record.Sample, 0, r.o.SampleMs)
		}
		condition, previous = bucket.IfToken(token), &record.Sample
	case records.CapacityRefreshing:
		if expires := r.claimExpires(record, now); expires > now {
			bound := arith.SatMulU64(previousIntervals, r.o.SampleMs)
			if sample := record.Previous; sample != nil && youngerThan(*sample, now, bound) {
				if trace.Fleet.On() {
					r.traceDecide(ctx, "displaced_served", now, sample, expires, bound)
				}
				return r.viewOf(ctx, *sample)
			}
			if trace.Fleet.On() {
				r.traceDecide(ctx, "being_refreshed", now, record.Previous, expires, bound)
			}
			return View{}, errBeingRefreshed
		}
		if trace.Fleet.On() {
			r.traceDecide(ctx, "claim_expired_refresh", now, record.Previous, record.ExpiresMs, r.o.SampleMs)
		}
		condition, previous = bucket.IfToken(token), record.Previous
	default:
		if trace.Fleet.On() {
			r.traceDecide(ctx, "absent_refresh", now, nil, 0, r.o.SampleMs)
		}
	}
	return r.refresh(ctx, now, condition, previous, nil)
}

func (r *Reader) traceDecide(ctx context.Context, outcome string, now uint64, sample *records.CapacitySample, claimExpiresMs, limitMs uint64) {
	attrs := []slog.Attr{trace.Outcome(outcome), slog.Uint64("now_ms", now), slog.Uint64("limit_ms", limitMs),
		slog.Bool("has_sample", sample != nil)}
	if sample != nil {
		age, ok := sample.AgeMs(now)
		attrs = append(attrs, slog.Uint64("started_ms", sample.StartedMs), slog.Int("leases", len(sample.Leases)))
		if ok {
			attrs = append(attrs, slog.Uint64("age_ms", age))
		} else {
			attrs = append(attrs, slog.Bool("from_future", true))
		}
	}
	if claimExpiresMs > 0 {
		attrs = append(attrs, slog.Uint64("claim_expires_ms", claimExpiresMs))
	}
	trace.Fleet.Event(ctx, "fleet.capacity.sample.decide", attrs...)
}

func (r *Reader) refresh(ctx context.Context, now uint64, condition bucket.Precondition, previous *records.CapacitySample, damaged *undecodableRecord) (view View, err error) {
	expires := arith.SatAddU64(now, records.CapacityClaimMs(r.o.SampleMs))
	ctx, span := trace.Fleet.Begin(ctx, "fleet.capacity.refresh", slog.Uint64("now_ms", now),
		slog.Uint64("claim_expires_ms", expires), slog.Bool("has_previous", previous != nil))
	if span.On() {
		defer func() {
			span.End(slog.Uint64("taken_ms", view.TakenMs), slog.Int("peers", len(view.Peers)), trace.Err(err))
		}()
	}
	var token string
	claim := records.CapacityRefreshing{ExpiresMs: expires, HoldMs: records.CapacityClaimMs(r.o.SampleMs), Previous: previous}
	switch claim := r.put(ctx, claim, condition).(type) {
	case outcome.Rejected:
		if trace.Fleet.On() {
			trace.Fleet.Event(ctx, "fleet.capacity.refresh.claim", trace.Outcome("lost"), slog.Uint64("claim_expires_ms", expires))
		}
		return View{}, errClaimedByOther
	case outcome.NotApplied, outcome.Ambiguous:
		if trace.Fleet.On() {
			trace.Fleet.Event(ctx, "fleet.capacity.refresh.claim", trace.Outcome("failed:"+outcome.WriteName(claim)),
				slog.Uint64("claim_expires_ms", expires), trace.Err(outcome.WriteErr(claim)))
		}
		if damaged != nil && r.due("replace the shared sample") {
			r.o.Logger.WarnContext(ctx, "the shared fleet sample does not decode and could not be replaced; the next read tries again",
				"event", "fleet_sample_record_replace_failed", logline.Error(outcome.WriteErr(claim)))
		}
		return View{}, outcome.WriteErr(claim)
	case outcome.Applied:
		token = claim.Token
	}
	if r.o.WallMs() >= expires {
		if trace.Fleet.On() {
			trace.Fleet.Event(ctx, "fleet.capacity.refresh.claim", trace.Outcome("expired"), slog.Uint64("claim_expires_ms", expires))
		}
		return View{}, errClaimExpired
	}
	if trace.Fleet.On() {
		trace.Fleet.Event(ctx, "fleet.capacity.refresh.claim", trace.Outcome("won"), slog.Uint64("claim_expires_ms", expires))
	}
	if damaged != nil {
		r.o.Logger.WarnContext(ctx, "replaced the shared fleet sample: it did not decode, and nothing had rewritten it",
			"event", "fleet_sample_record_replaced", logline.Error(damaged.err))
	}
	started := r.o.WallMs()
	leases, leftOut, err := r.scan(ctx)
	if err == nil && len(leases) == 0 {
		err = errNoLeases
	}
	if err != nil {
		if previous != nil {
			restored := r.put(ctx, records.CapacityReady{Sample: *previous}, bucket.IfToken(token))
			if trace.Fleet.On() {
				trace.Fleet.Event(ctx, "fleet.capacity.refresh.restore", trace.Outcome(outcome.WriteName(restored)),
					slog.Uint64("previous_started_ms", previous.StartedMs), trace.Err(outcome.WriteErr(restored)))
			}
		}
		return View{}, err
	}
	sample := records.CapacitySample{StartedMs: started, Leases: leases, LeftOut: leftOut}
	switch published := r.put(ctx, records.CapacityReady{Sample: sample}, bucket.IfToken(token)).(type) {
	case outcome.Rejected:
		if trace.Fleet.On() {
			trace.Fleet.Event(ctx, "fleet.capacity.refresh.publish", trace.Outcome("replaced"), slog.Uint64("started_ms", started),
				slog.Int("leases", len(leases)))
		}
		return View{}, errClaimReplaced
	case outcome.NotApplied, outcome.Ambiguous:
		if trace.Fleet.On() {
			trace.Fleet.Event(ctx, "fleet.capacity.refresh.publish", trace.Outcome("failed:"+outcome.WriteName(published)),
				slog.Uint64("started_ms", started), slog.Int("leases", len(leases)), trace.Err(outcome.WriteErr(published)))
		}
		return View{}, outcome.WriteErr(published)
	case outcome.Applied:
		if trace.Fleet.On() {
			trace.Fleet.Event(ctx, "fleet.capacity.refresh.publish", trace.Outcome("applied"), slog.Uint64("started_ms", started),
				slog.Int("leases", len(leases)))
		}
	}
	now = r.o.WallMs()
	if now >= expires || !youngerThan(sample, now, r.o.SampleMs) {
		if trace.Fleet.On() {
			trace.Fleet.Event(ctx, "fleet.capacity.refresh.expired", slog.Uint64("now_ms", now), slog.Uint64("started_ms", started),
				slog.Uint64("claim_expires_ms", expires), slog.Uint64("sample_ms", r.o.SampleMs))
		}
		return View{}, errSampleExpired
	}
	r.o.Logger.InfoContext(ctx, "refreshed the shared fleet sample", "event", "fleet_sample_refreshed",
		"leases", len(leases), "elapsed_ms", arith.SatSubU64(now, started))
	return r.viewOf(ctx, sample)
}

func (r *Reader) put(ctx context.Context, record records.CapacityRecord, condition bucket.Precondition) outcome.Write {
	switch stamped := record.(type) {
	case records.CapacityRefreshing:
		stamped.Writer = r.o.Stamps.Next()
		record = stamped
	case records.CapacityReady:
		stamped.Sample.Writer = r.o.Stamps.Next()
		record = stamped
	}
	return r.o.Bucket.PutCAS(ctx, records.CapacitySampleKey, records.Encode(record), condition)
}

func (r *Reader) load(ctx context.Context) outcome.Read[records.CapacityRecord] {
	switch read := r.o.Bucket.Lookup(ctx, records.CapacitySampleKey).(type) {
	case outcome.Found[[]byte]:
		record, err := records.DecodeCapacityRecord(read.Value)
		if err != nil {
			return outcome.Failed[records.CapacityRecord]{Err: &undecodableRecord{token: read.Token, err: fmt.Errorf("decode %s: %w", records.CapacitySampleKey, err)}}
		}
		return outcome.Found[records.CapacityRecord]{Value: record, Token: read.Token}
	case outcome.Absent[[]byte]:
		return outcome.Absent[records.CapacityRecord]{}
	case outcome.Failed[[]byte]:
		return outcome.Failed[records.CapacityRecord]{Err: read.Err}
	default:
		return outcome.Failed[records.CapacityRecord]{Err: outcome.ErrNoOutcome}
	}
}

type undecodableRecord struct {
	token string
	err   error
}

func (e *undecodableRecord) Error() string { return e.err.Error() }
func (e *undecodableRecord) Unwrap() error { return e.err }

func (r *Reader) abandoned(ctx context.Context, garbled *undecodableRecord, now uint64) bool {
	bound := arith.SatMulU64(previousIntervals, r.o.SampleMs)
	r.mu.Lock()
	if r.undecodable.token != garbled.token || now < r.undecodable.firstMs {
		r.undecodable.token, r.undecodable.firstMs = garbled.token, now
	}
	first := r.undecodable.firstMs
	r.mu.Unlock()
	if now-first >= bound {
		return true
	}
	if r.due("the shared sample does not decode") {
		r.o.Logger.WarnContext(ctx, "the shared fleet sample does not decode; it is replaced once nothing has rewritten it for a while",
			"event", "fleet_sample_record_undecodable", "unchanged_ms", now-first, "replaced_after_ms", bound, logline.Error(garbled.err))
	}
	return false
}

func youngerThan(sample records.CapacitySample, now, limitMs uint64) bool {
	age, ok := sample.AgeMs(now)
	return ok && age < limitMs
}

func (r *Reader) viewOf(ctx context.Context, sample records.CapacitySample) (View, error) {
	var judge func(records.NodeLease) uint64
	if !r.samples.Written() {
		now := r.o.WallMs()
		r.mu.Lock()
		fresh := sample.StartedMs > r.observedMs
		if fresh {
			r.observedMs = sample.StartedMs
		}
		r.mu.Unlock()
		judge = func(lease records.NodeLease) uint64 {
			if fresh {
				return r.samples.Until(stopwatch.LeaseRecord(lease), now)
			}
			return r.samples.Peek(stopwatch.LeaseRecord(lease), now)
		}
	}
	peers, unreadable := sample.JudgedPeers(judge)
	r.reportUnreadable(ctx, unreadable)
	return View{TakenMs: sample.StartedMs, Peers: peers, LeftOut: sample.LeftOut + len(unreadable), NoCells: sample.NoCells()}, nil
}

func (r *Reader) ClassInstances(ctx context.Context, class, exclude string) outcome.Read[coretypes.InstanceCount] {
	record, found, err := outcome.Get(r.load(ctx))
	if err != nil {
		if trace.Fleet.On() {
			trace.Fleet.Event(ctx, "fleet.capacity.class_instances", slog.String("class", class), slog.String("exclude", exclude),
				trace.Outcome("load_failed"), slog.Uint64("total", 0), trace.Err(err))
		}
		return outcome.Failed[coretypes.InstanceCount]{Err: err}
	}
	if !found {
		return outcome.Absent[coretypes.InstanceCount]{}
	}
	var sample records.CapacitySample
	switch record := record.(type) {
	case records.CapacityReady:
		sample = record.Sample
	case records.CapacityRefreshing:
		if record.Previous == nil {
			return outcome.Absent[coretypes.InstanceCount]{}
		}
		sample = *record.Previous
	}
	count := coretypes.InstanceCount{Omitted: sample.LeftOut}
	for _, raw := range sample.Leases {
		lease, err := records.DecodeNodeLease(raw)
		if err != nil {
			count.Omitted++
			continue
		}
		if lease.Node != exclude {
			count.Total += lease.Load.ContainerInstances[class]
		}
	}
	if trace.Fleet.On() {
		source := "absent"
		switch record := record.(type) {
		case records.CapacityReady:
			source = "ready"
		case records.CapacityRefreshing:
			source = "refreshing_without_previous"
			if record.Previous != nil {
				source = "refreshing_previous"
			}
		}
		trace.Fleet.Event(ctx, "fleet.capacity.class_instances", slog.String("class", class), slog.String("exclude", exclude),
			trace.Outcome(source), slog.Uint64("sample_started_ms", sample.StartedMs), slog.Int("leases", len(sample.Leases)),
			slog.Uint64("total", count.Total))
	}
	return outcome.Found[coretypes.InstanceCount]{Value: count}
}
