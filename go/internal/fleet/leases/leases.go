package leases

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/bucket"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/place"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/records"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/stopwatch"
	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/parts"
	"github.com/Cell-Objects/mitosis-go/go/internal/trace"
)

type Bucket interface {
	Lookup(ctx context.Context, key string) outcome.Read[[]byte]
	PutCAS(ctx context.Context, key string, body []byte, condition bucket.Precondition) outcome.Write
}

type Clock interface {
	WallMs() uint64
	MonoMs() uint64
}

type Options struct {
	Bucket           Bucket `required:"reads other nodes' leases"`
	SelfBucket       Bucket `required:"writes this node's lease, behind no other traffic"`
	Node             string
	ProbePublicKey   string
	Load             *LiveLoad `required:"the load each lease publishes"`
	Clock            Clock     `required:"judges whether a lease has run out"`
	Logger           *slog.Logger
	TTLMs            uint64
	ResumeGeneration option.Opt[string]
	Follower         bool
	Watch            *stopwatch.Watch `optional:"the store judges by a watch of its own, over TTLMs (or 10 s): the same rule, only not shared with the dead-node clean-up"`
	Machine          string
	Place            place.ID
	Superseded       func() (bool, error) `required:"a renewal looks for a newer run on this node's data directory (a cloned volume, NFS without locks); NeverSuperseded where there is none"`
	Start            uint64
	Stamps           *place.Stamps `optional:"the writes name the run of ProbePublicKey, or a run drawn for them"`
}

type Store struct {
	o   Options
	log ownLog

	ctx       context.Context
	stop      context.CancelFunc
	requests  sync.WaitGroup
	blocked   blockedBy
	unknownMu sync.Mutex
	unknownAt map[string]time.Time
}

func New(o Options) *Store {
	parts.Must(o)
	if o.Logger == nil {
		o.Logger = slog.Default()
	}
	if o.Watch == nil {
		o.Watch = stopwatch.New(cmp.Or(o.TTLMs, 10_000))
	}
	if o.Stamps == nil {
		o.Stamps = place.OwnStamps()
		if run, err := place.ParseRun(o.ProbePublicKey); err == nil {
			o.Stamps = place.NewStamps(run)
		}
	}
	s := &Store{o: o}
	s.log.changed = make(chan struct{})
	s.ctx, s.stop = context.WithCancel(context.Background())
	return s
}

func (s *Store) Close() {
	s.stop()
	s.requests.Wait()
}

var ErrClosed = errors.New("the lease writer is gone")

var ErrUnknownLogState = errors.New("unknown log record state")

const unknownLogNotice = time.Minute

func (s *Store) Read(ctx context.Context, node string) outcome.Read[core.NodeLeaseRecord] {
	result := s.judged(readLease(ctx, s.o.Bucket, node))
	_, _, err := outcome.Get(result)
	if errors.Is(err, ErrUnknownLogState) {
		s.noticeUnknown(ctx, node, err)
	}
	return result
}

func (s *Store) noticeUnknown(ctx context.Context, node string, err error) {
	s.unknownMu.Lock()
	last, seen := s.unknownAt[node]
	now := time.Now()
	due := !seen || now.Sub(last) >= unknownLogNotice
	if due {
		if s.unknownAt == nil {
			s.unknownAt = map[string]time.Time{}
		}
		s.unknownAt[node] = now
	}
	s.unknownMu.Unlock()
	if due {
		s.o.Logger.WarnContext(ctx, "a node's lease carries a log state this build does not know; its cells are neither "+
			"routed to it nor taken over until a node that knows the state recovers them", "event", "node_lease_unknown_log_state",
			"node", node, logline.Error(err))
	}
}

func (s *Store) judged(read outcome.Read[core.NodeLeaseRecord], lease records.NodeLease) outcome.Read[core.NodeLeaseRecord] {
	switch found := read.(type) {
	case outcome.Found[core.NodeLeaseRecord]:
		own := found.Value.Generation == s.o.ProbePublicKey && s.o.ProbePublicKey != ""
		if own || s.o.ResumeGeneration == option.Some(found.Value.Generation) {
			return read
		}
		record := found.Value
		record.ExpiresMs = s.o.Watch.Judge(lease, s.o.Clock.WallMs())
		return outcome.Found[core.NodeLeaseRecord]{Value: record, Token: found.Token}
	case outcome.Absent[core.NodeLeaseRecord], outcome.Failed[core.NodeLeaseRecord]:
	}
	return read
}

func recordOf(read outcome.Read[core.NodeLeaseRecord]) core.NodeLeaseRecord {
	switch read := read.(type) {
	case outcome.Found[core.NodeLeaseRecord]:
		return read.Value
	case outcome.Absent[core.NodeLeaseRecord], outcome.Failed[core.NodeLeaseRecord]:
	}
	return core.NodeLeaseRecord{}
}

func read(ctx context.Context, b Bucket, node string) outcome.Read[core.NodeLeaseRecord] {
	result, _ := readLease(ctx, b, node)
	return result
}

func readLease(ctx context.Context, b Bucket, node string) (outcome.Read[core.NodeLeaseRecord], records.NodeLease) {
	var none core.NodeLeaseRecord
	var undecoded records.NodeLease
	var stored outcome.Found[[]byte]
	switch read := b.Lookup(ctx, records.NodeLeaseKey(node)).(type) {
	case outcome.Found[[]byte]:
		stored = read
	case outcome.Absent[[]byte]:
		if trace.Fleet.On() {
			traceLeaseRead(ctx, node, "absent", none, nil)
		}
		return outcome.Absent[core.NodeLeaseRecord]{}, undecoded
	case outcome.Failed[[]byte]:
		if trace.Fleet.On() {
			traceLeaseRead(ctx, node, "failed", none, read.Err)
		}
		return outcome.Failed[core.NodeLeaseRecord]{Err: read.Err}, undecoded
	}
	lease, err := records.DecodeNodeLease(stored.Value)
	if err != nil {
		if trace.Fleet.On() {
			traceLeaseRead(ctx, node, "undecodable", none, err)
		}
		return outcome.Failed[core.NodeLeaseRecord]{Err: fmt.Errorf("decode %s: %w", records.NodeLeaseKey(node), err)}, undecoded
	}
	record := core.NodeLeaseRecord{
		Node:         lease.Node,
		Addr:         lease.Addr,
		ExpiresMs:    lease.ExpiresMs,
		PeerProtocol: lease.PeerProtocol,
		Generation:   lease.Generation,
		Etag:         stored.Token,
	}
	if lease.Log != nil {
		state, ok := lease.Log.LogState()
		if !ok {
			err := fmt.Errorf("decode %s: %w %q", records.NodeLeaseKey(node), ErrUnknownLogState, lease.Log.State)
			if trace.Fleet.On() {
				traceLeaseRead(ctx, node, "unknown_log_state", none, err)
			}
			return outcome.Failed[core.NodeLeaseRecord]{Err: err}, lease
		}
		record.LogState = option.Some(state)
	}
	if trace.Fleet.On() {
		traceLeaseRead(ctx, node, "found", record, nil)
	}
	return outcome.Found[core.NodeLeaseRecord]{Value: record, Token: stored.Token}, lease
}

func traceLeaseRead(ctx context.Context, node, outcome string, record core.NodeLeaseRecord, err error) {
	attrs := []slog.Attr{slog.String("node", node), trace.Outcome(outcome), trace.Err(err)}
	if outcome == "found" {
		attrs = append(attrs, slog.String("record_node", record.Node), slog.String("addr", record.Addr),
			slog.Uint64("expires_ms", record.ExpiresMs), slog.Uint64("peer_protocol", uint64(record.PeerProtocol)),
			slog.String("process_generation", record.Generation), slog.Any("log_state", record.LogState),
			slog.String("cas", record.Etag))
	}
	trace.Fleet.Event(ctx, "fleet.leases.read", attrs...)
}
