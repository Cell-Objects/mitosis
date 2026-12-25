package record

import (
	"context"
	"fmt"
	"log/slog"
	"strings"

	"github.com/Cell-Objects/mitosis-go/go/internal/core/ordered"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/bucket"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/place"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/records"
	"github.com/Cell-Objects/mitosis-go/go/internal/logtier"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
	"github.com/Cell-Objects/mitosis-go/go/internal/trace"
)

type Bucket interface {
	Lookup(ctx context.Context, key string) outcome.Read[[]byte]
	PutCAS(ctx context.Context, key string, body []byte, condition bucket.Precondition) outcome.Write
}

type Record struct {
	Log   logtier.LogRecord
	Lease records.NodeLease
	Token string
}

type Store struct {
	bucket Bucket
	stamps *place.Stamps
}

func NewStore(b Bucket, stamps *place.Stamps) *Store {
	if stamps == nil {
		stamps = place.OwnStamps()
	}
	return &Store{bucket: b, stamps: stamps}
}

func (s *Store) Read(ctx context.Context, session string) (result outcome.Read[Record]) {

	node, generation, _ := strings.Cut(session, "/")
	key := records.NodeLeaseKey(node)
	read := s.bucket.Lookup(ctx, key)
	why := "the lease"
	if trace.NodeLog.On() {
		defer func() {
			record, found, err := outcome.Get(result)
			trace.NodeLog.Event(ctx, "nodelog.record.read", trace.Answer(read, slog.String("session", session), slog.String("key", key),
				slog.String("reason", why), slog.Bool("record", found), slog.String("state", record.Log.State.String()),
				trace.Epoch(record.Log.Epoch), slog.Any("refused", err))...)
		}()
	}
	var stored outcome.Found[[]byte]
	switch read := read.(type) {
	case outcome.Found[[]byte]:
		stored = read
	case outcome.Absent[[]byte]:
		why = "no lease"
		return outcome.Absent[Record]{}
	case outcome.Failed[[]byte]:
		return outcome.Failed[Record]{Err: read.Err}
	}
	lease, err := records.DecodeNodeLease(stored.Value)
	if err != nil {
		return outcome.Failed[Record]{Err: fmt.Errorf("decode %s: %w", key, err)}
	}
	if generation != "" && lease.Generation != generation {
		why = "another generation: the session was recovered before it was replaced"
		return outcome.Absent[Record]{}
	}
	if lease.Log == nil {
		why = "the lease has no log"
		return outcome.Absent[Record]{}
	}
	log, err := fromWire(*lease.Log)
	if err != nil {
		return outcome.Failed[Record]{Err: fmt.Errorf("decode %s: %w", key, err)}
	}
	return outcome.Found[Record]{Value: Record{Log: log, Lease: lease, Token: stored.Token}, Token: stored.Token}
}

func (s *Store) ReadRecord(ctx context.Context, session string) outcome.Read[logtier.LogRecord] {
	return outcome.Map(s.Read(ctx, session), func(record Record) logtier.LogRecord { return record.Log })
}

func (s *Store) WriteDead(ctx context.Context, session string, prior Record, next logtier.LogRecord) outcome.Write {
	node, _, _ := strings.Cut(session, "/")
	var folded records.NodeLog
	if prior.Lease.Log != nil {
		folded = *prior.Lease.Log
	}
	lease := prior.Lease
	lease.Writer = s.stamps.Next()
	lease.Log = new(toWire(next, folded.MayHaveFleetAcks, folded.Places))
	result := s.bucket.PutCAS(ctx, records.NodeLeaseKey(node), records.Encode(lease), bucket.IfToken(prior.Token))
	if trace.NodeLog.On() {
		trace.NodeLog.Event(ctx, "nodelog.record.write_dead", slog.String("session", session), trace.In(lease.Log),
			trace.Outcome(outcome.WriteName(result)), trace.Err(outcome.WriteErr(result)))
	}
	return result
}

func fromWire(log records.NodeLog) (logtier.LogRecord, error) {
	state, ok := log.LogState()
	if !ok {
		return logtier.LogRecord{}, fmt.Errorf("unknown log record state %q", log.State)
	}
	var ensemble ordered.OrderedSet[string]
	for _, member := range log.Ensemble {
		ensemble.Insert(member)
	}
	return logtier.LogRecord{
		Epoch:     log.Epoch,
		Ensemble:  ensemble,
		Tiered:    log.Tiered,
		State:     state,
		Claimant:  clone(log.Claimant),
		ClaimedMs: clone(log.ClaimedMs),
	}, nil
}

func toWire(log logtier.LogRecord, mayHaveFleetAcks bool, places map[string]place.Seen) records.NodeLog {
	var kept map[string]place.Seen
	for _, member := range log.Ensemble.Keys() {
		if at, named := places[member]; named && !at.ID.IsZero() {
			if kept == nil {
				kept = map[string]place.Seen{}
			}
			kept[member] = at
		}
	}
	return records.NodeLog{
		State:            strings.ToLower(log.State.String()),
		Epoch:            log.Epoch,
		Ensemble:         log.Ensemble.Keys(),
		Tiered:           log.Tiered,
		MayHaveFleetAcks: mayHaveFleetAcks,
		Claimant:         clone(log.Claimant),
		ClaimedMs:        clone(log.ClaimedMs),
		Places:           kept,
	}
}

func clone[T any](value *T) *T {
	if value == nil {
		return nil
	}
	return new(*value)
}
