package leases

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/arith"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/bucket"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/place"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/records"
	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
	"github.com/Cell-Objects/mitosis-go/go/internal/logtier"
	policyline "github.com/Cell-Objects/mitosis-go/go/internal/policy/line"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
)

const (
	minAttemptMs = 250
	maxAttemptMs = 2_500
)

var (
	errNoProbeKey = errors.New("refusing to publish a node lease without a signed-probe key")
	ErrTimedOut   = errors.New("no answer within the attempt's bound")
)

func (s *Store) attemptBound(authorityExpiresMs option.Opt[uint64]) (bound time.Duration, ok bool) {
	expires, ok := authorityExpiresMs.Get()
	if !ok {
		return 0, false
	}
	half := arith.SatSubU64(expires, s.o.Clock.WallMs()) / 2
	return time.Duration(min(max(half, minAttemptMs), maxAttemptMs)) * time.Millisecond, true
}

func bounded[T any](ctx context.Context, s *Store, bound time.Duration, hasBound bool, call func(context.Context) T) (answer T, ok bool) {
	var cancel context.CancelFunc
	if hasBound {
		ctx, cancel = context.WithTimeoutCause(ctx, bound, policyline.OwnLimit{Whose: policyline.Store})
	} else {
		ctx, cancel = context.WithCancel(ctx)
	}
	detach := context.AfterFunc(s.ctx, cancel)
	answers := make(chan T, 1)
	s.requests.Go(func() {
		defer cancel()
		defer detach()
		answers <- call(ctx)
	})
	select {
	case answer = <-answers:
	case <-ctx.Done():
		select {
		case answer = <-answers:
		default:
			return answer, false
		}
	}
	if deadline, has := ctx.Deadline(); has && !time.Now().Before(deadline) {
		return answer, false
	}
	return answer, true
}

type WriteRequest struct {
	Guard              core.CasGuard
	Record             core.NodeLeaseRecord
	Released           bool
	AuthorityExpiresMs option.Opt[uint64]
}

type WriteResult struct {
	Write           outcome.Write
	StampedLogState option.Opt[logtier.LogState]
}

func (s *Store) Write(ctx context.Context, request WriteRequest) WriteResult {
	started := s.o.Clock.MonoMs()
	kind := attemptKind(request.AuthorityExpiresMs)
	s.o.Logger.InfoContext(ctx, "node lease attempt started", "event", "node_lease_attempt_started",
		"node", s.o.Node, "attempt", kind, "prior_authority_headroom_ms", s.headroom(request.AuthorityExpiresMs))

	result := s.write(ctx, request)
	level := slog.LevelWarn
	if _, applied := outcome.Landed(result.Write); applied {
		s.blocked.clear()
		level = slog.LevelInfo
	}
	s.o.Logger.Log(ctx, level, "node lease attempt completed", "event", "node_lease_attempt",
		"node", s.o.Node, "attempt", kind, "outcome", outcome.WriteName(result.Write),
		"elapsed_ms", arith.SatSubU64(s.o.Clock.MonoMs(), started),
		"prior_authority_headroom_ms", s.headroom(request.AuthorityExpiresMs),
		"candidate_headroom_ms", arith.SatSubU64(request.Record.ExpiresMs, s.o.Clock.WallMs()),
		logline.Error(outcome.WriteErr(result.Write)))
	return result
}

func (s *Store) write(ctx context.Context, request WriteRequest) WriteResult {
	if s.o.ProbePublicKey == "" {
		return WriteResult{Write: outcome.NotApplied{Err: errNoProbeKey}}
	}
	if request.AuthorityExpiresMs.IsSome() && !request.Released && s.superseded(ctx) {
		return WriteResult{Write: outcome.NotApplied{Err: errSuperseded}}
	}
	seq, log := s.log.snapshot()
	var stamped option.Opt[logtier.LogState]
	if log != nil {
		if state, ok := log.LogState(); ok {
			stamped = option.Some(state)
		}
	}
	writer, held := s.o.Stamps.Next(), place.Writer{}
	if writer.Run.String() == request.Record.Generation {
		held = writer
	}
	body := records.Encode(records.NodeLease{
		Node:           request.Record.Node,
		ExpiresMs:      request.Record.ExpiresMs,
		Addr:           request.Record.Addr,
		ProbePublicKey: s.o.ProbePublicKey,
		PeerProtocol:   request.Record.PeerProtocol,
		PacedHandoff:   true,
		Generation:     request.Record.Generation,
		Log:            log,
		Load:           s.o.Load.Record(s.o.Clock.WallMs()),
		Follower:       s.o.Follower,
		Released:       request.Released,
		Machine:        s.o.Machine,
		Place:          s.o.Place,
		Start:          s.o.Start,
		Writer:         writer,
		Held:           held,
	})
	condition := bucket.IfAbsent()
	if match, ok := request.Guard.(core.CasGuardMatch); ok {
		condition = bucket.IfToken(match.Etag)
	}
	key := records.NodeLeaseKey(s.o.Node)
	bound, hasBound := s.attemptBound(request.AuthorityExpiresMs)
	result, ok := bounded(ctx, s, bound, hasBound, func(ctx context.Context) outcome.Write {
		return s.o.SelfBucket.PutCAS(ctx, key, body, condition)
	})
	if !ok {
		result = outcome.Ambiguous{Err: fmt.Errorf("write %s: %w", key, ErrTimedOut)}
	}
	if _, applied := outcome.Landed(result); applied {
		s.log.landed(seq)
	}
	return WriteResult{Write: result, StampedLogState: stamped}
}

func (r WriteResult) Event(op core.OpId, nowMonoMs uint64) core.EventNodeLeaseCasCompleted {
	event := core.EventNodeLeaseCasCompleted{Op: op, NowMonoMs: nowMonoMs, StampedLogState: r.StampedLogState,
		Result: option.Err[core.LeaseCasOutcome](core.FailureAmbiguous)}
	switch did := r.Write.(type) {
	case outcome.Applied:
		event.Result = option.Ok[core.Failure, core.LeaseCasOutcome](core.LeaseCasOutcomeApplied{Etag: did.Token})
	case outcome.Rejected:
		event.Result = option.Ok[core.Failure, core.LeaseCasOutcome](core.LeaseCasOutcomeRejected{})
	case outcome.NotApplied:
		event.Result = option.Err[core.LeaseCasOutcome](core.FailureDefinite)
	case outcome.Ambiguous:
		event.Result = option.Err[core.LeaseCasOutcome](core.FailureAmbiguous)
	}
	return event
}

type SelfRead struct {
	Read           outcome.Read[core.NodeLeaseRecord]
	WallMs, MonoMs uint64
}

func (s *Store) ReadSelf(ctx context.Context, authorityExpiresMs option.Opt[uint64]) SelfRead {
	started := s.o.Clock.MonoMs()
	bound, hasBound := s.attemptBound(authorityExpiresMs)
	var raw outcome.Read[core.NodeLeaseRecord]
	got, ok := bounded(ctx, s, bound, hasBound, func(ctx context.Context) outcome.Read[core.NodeLeaseRecord] {
		read, lease := readLease(ctx, s.o.SelfBucket, s.o.Node)
		raw = read
		if lease.Held.Run == s.o.Stamps.Run() {
			s.o.Stamps.Saw(lease.Held.Seq)
		}
		return s.judged(read, lease)
	})
	if !ok {
		got = outcome.Failed[core.NodeLeaseRecord]{Err: fmt.Errorf("read %s: %w", records.NodeLeaseKey(s.o.Node), ErrTimedOut)}
	}
	result := SelfRead{Read: got, MonoMs: s.o.Clock.MonoMs()}
	result.WallMs = s.o.Clock.WallMs()

	elapsed, boundMs := arith.SatSubU64(result.MonoMs, started), bound.Milliseconds()
	headroom, kind := s.headroom(authorityExpiresMs), attemptKind(authorityExpiresMs)
	if !ok {
		s.o.Logger.WarnContext(ctx, "node lease read-back timed out; retrying from held authority",
			"event", "node_lease_readback_timeout", "node", s.o.Node, "attempt", kind, "bound_ms", boundMs,
			"elapsed_ms", elapsed, "prior_authority_headroom_ms", headroom)
		return result
	}
	_, found, err := outcome.Get(got)
	word, level, message := "found", slog.LevelInfo, "node lease read-back completed"
	switch {
	case err != nil:
		word, level, message = "definite_failure", slog.LevelWarn, "node lease read-back found no record of ours"
	case !found:
		word, level, message = "absent", slog.LevelWarn, "node lease read-back found no record of ours"
	}
	s.o.Logger.Log(ctx, level, message, "event", "node_lease_readback", "node", s.o.Node, "attempt", kind,
		"outcome", word, "elapsed_ms", elapsed, "bound_ms", boundMs, "prior_authority_headroom_ms", headroom)
	if authorityExpiresMs.IsNone() && err == nil {
		spec := core.NodeLeaseSpec{Generation: s.o.ProbePublicKey, ResumeGeneration: s.o.ResumeGeneration}
		s.sighted(ctx, recordOf(raw), found && core.ForeignLiveLease(recordOf(got), spec, result.WallMs), result.WallMs)
	}
	return result
}

func (r SelfRead) Event(op core.OpId) core.EventSelfNodeLeaseRead {
	event := core.EventSelfNodeLeaseRead{Op: op, NowMs: r.WallMs, NowMonoMs: r.MonoMs}
	record, err := outcome.Optional(r.Read)
	if err != nil {
		event.Result = option.Err[option.Opt[core.NodeLeaseRecord]](core.FailureDefinite)
	} else {
		event.Result = option.Ok[core.Failure](record)
	}
	return event
}

func attemptKind(authorityExpiresMs option.Opt[uint64]) string {
	if authorityExpiresMs.IsSome() {
		return "renew"
	}
	return "acquire"
}

func (s *Store) headroom(expiresMs option.Opt[uint64]) uint64 {
	expires, ok := expiresMs.Get()
	if !ok {
		return 0
	}
	return arith.SatSubU64(expires, s.o.Clock.WallMs())
}
