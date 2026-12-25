package actorport

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"sync"

	"github.com/Cell-Objects/mitosis-go/go/internal/actor"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/coretypes"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/leases"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/place"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/records"
	"github.com/Cell-Objects/mitosis-go/go/internal/logtier"
	"github.com/Cell-Objects/mitosis-go/go/internal/nodelog/leader"
	"github.com/Cell-Objects/mitosis-go/go/internal/nodelog/leader/record"
	"github.com/Cell-Objects/mitosis-go/go/internal/nodelog/takeover"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
	"github.com/Cell-Objects/mitosis-go/go/internal/replica/bundle"
	"github.com/Cell-Objects/mitosis-go/go/internal/trace"
)

type Nudger interface{ TryTell(actor.Message) bool }

type LeaseLog struct {
	Store *leases.Store `required:"writes the log's state into the node's lease"`
	Actor Nudger        `required:"asks the actor for a lease write"`
}

var _ record.Lease = LeaseLog{}

func (l LeaseLog) SetOwnLog(log records.NodeLog) uint64 { return l.Store.SetOwnLog(&log) }

func (l LeaseLog) OwnLog() (records.NodeLog, bool) {
	log := l.Store.OwnLog()
	if log == nil {
		return records.NodeLog{}, false
	}
	return *log, true
}

func (l LeaseLog) AppliedLog() (uint64, <-chan struct{}) { return l.Store.AppliedLog() }

func (l LeaseLog) Renew() {
	if !l.Actor.TryTell(actor.MsgNudgeNodeLease{}) && trace.Fleet.On() {
		trace.Fleet.Event(context.Background(), "fleet.actorport.nudge.dropped", trace.Outcome("mailbox_full"))
	}
}

func (l LeaseLog) Closed() <-chan struct{} { return l.Store.Closed() }

type LeaseBucket interface {
	Lookup(ctx context.Context, key string) outcome.Read[[]byte]
}

type Leases struct {
	Bucket LeaseBucket `required:"reads other nodes' leases"`
}

func (l Leases) ReadLease(ctx context.Context, node string) (result outcome.Read[records.NodeLease]) {
	key := records.NodeLeaseKey(node)
	read := l.Bucket.Lookup(ctx, key)
	if trace.Fleet.On() {
		defer func() {
			lease, _, err := outcome.Get(result)
			trace.Fleet.Event(ctx, "fleet.actorport.lease.read", trace.Answer(read, trace.Peer(node), slog.String("key", key),
				slog.Uint64("expires_ms", lease.ExpiresMs), slog.Bool("has_log", lease.Log != nil), slog.Any("refused", err))...)
		}()
	}
	switch read := read.(type) {
	case outcome.Found[[]byte]:
		lease, err := records.DecodeNodeLease(read.Value)
		if err != nil {
			return outcome.Failed[records.NodeLease]{Err: fmt.Errorf("decode %s: %w", key, err)}
		}
		return outcome.Found[records.NodeLease]{Value: lease, Token: read.Token}
	case outcome.Absent[[]byte]:
		return outcome.Absent[records.NodeLease]{}
	case outcome.Failed[[]byte]:
		return outcome.Failed[records.NodeLease]{Err: read.Err}
	}
	return outcome.Failed[records.NodeLease]{Err: outcome.ErrNoOutcome}
}

type Members struct {
	Leases Leases
	TTLMs  uint64
}

var _ takeover.Members = Members{}

func (m Members) ReadNodeLease(ctx context.Context, node string) outcome.Read[records.NodeLease] {
	return m.Leases.ReadLease(ctx, node)
}

func (m Members) LeaseTTLMs() uint64 { return m.TTLMs }

type Records struct {
	Store *record.Store `required:"reads the log records in the leases"`
}

var _ takeover.Records = Records{}

func (r Records) Read(ctx context.Context, session string) outcome.Read[takeover.Record] {
	return outcome.Map(r.Store.Read(ctx, session), func(value record.Record) takeover.Record { return takeover.Record(value) })
}

func (r Records) WriteDead(ctx context.Context, session string, prior takeover.Record, next logtier.LogRecord) outcome.Write {
	return r.Store.WriteDead(ctx, session, record.Record(prior), next)
}

type Bundles struct {
	Index *leader.BundleIndex `required:"knows which saves a bundle in the bucket holds"`
}

var _ takeover.BundleIndex = Bundles{}

func (b Bundles) Rows(key string) ([]bundle.Row, bool) { return b.Index.Rows(key) }

func (b Bundles) BundlesFor(cell string) []takeover.RetainedBundle {
	held := b.Index.BundlesFor(cell)
	out := make([]takeover.RetainedBundle, len(held))
	for i, kept := range held {
		out[i] = takeover.RetainedBundle{Key: kept.Key, Rows: kept.Rows}
	}
	return out
}

func (b Bundles) Remove(keys []string) { b.Index.Remove(keys) }

type CapacitySource interface {
	Recruits(ctx context.Context) ([]coretypes.CapacityPeer, map[string]place.Seen, error)
}

type CapacityPeers struct {
	Source CapacitySource `required:"the nodes that may be asked to keep copies"`

	mu        sync.Mutex
	followers map[string]place.Seen
}

var (
	_ leader.Peers               = (*CapacityPeers)(nil)
	_ leader.FollowerEligibility = (*CapacityPeers)(nil)
)

func (p *CapacityPeers) ReadCapacityPeers(ctx context.Context) ([]coretypes.CapacityPeer, error) {
	peers, followers, err := p.Source.Recruits(ctx)
	if err != nil {
		return nil, err
	}
	p.mu.Lock()
	p.followers = followers
	p.mu.Unlock()
	return peers, nil
}

func (p *CapacityPeers) MayFollow(node string) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	_, may := p.followers[node]
	return may
}

func (p *CapacityPeers) PlaceOf(node string) place.Seen {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.followers[node]
}

func Authorize(add func(http.Header) bool) func(http.Header) error {
	return func(header http.Header) error {
		if add != nil {
			add(header)
		}
		return nil
	}
}
