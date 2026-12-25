package takeover

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/core/arith"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/place"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/stopwatch"
	"github.com/Cell-Objects/mitosis-go/go/internal/logtier"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
)

const (
	claimTTL   = 30 * time.Second
	ClaimTTLMs = uint64(claimTTL / time.Millisecond)
	claimPoll  = 250 * time.Millisecond
	heartbeat  = 5 * time.Second
	waitReport = 30 * time.Second
)

type claim struct {
	records   Records
	clock     Clock
	self      place.Session
	dead      string
	beaten    time.Duration
	why       map[string]string
	works     bool
	refreshed bool
	glance    bool
}

func (r *Recoverer) newClaim(dead string) *claim {
	return &claim{records: r.Records, clock: r.Clock, self: r.self, dead: dead, beaten: r.Clock.Now()}
}

func claimedBy(log *logtier.LogRecord, self place.Session) bool {
	return logtier.RecoveryClaimedBy(log, self.String())
}

func startClaim(log *logtier.LogRecord, self place.Session, nowMs uint64) (logtier.LogRecord, bool) {
	return logtier.StartRecovery(log, self.String(), nowMs)
}

func takeOverClaim(log *logtier.LogRecord, self place.Session, nowMs, staleAfterMs uint64) (logtier.LogRecord, bool) {
	return logtier.TakeOverRecovery(log, self.String(), nowMs, staleAfterMs)
}

func refreshClaim(log *logtier.LogRecord, self place.Session, nowMs uint64) (logtier.LogRecord, bool) {
	return logtier.RefreshRecovery(log, self.String(), nowMs)
}

func claimantOf(log *logtier.LogRecord) (place.Session, bool) {
	if log.Claimant == nil {
		return place.Session{}, false
	}
	return place.ParseSession(*log.Claimant)
}

func (r *Recoverer) judgedClaim(dead string, record Record, nowMs uint64) logtier.LogRecord {
	log := record.Log
	if r.Claims.Written() || log.State != logtier.LogStateRecovering || log.Claimant == nil || log.ClaimedMs == nil {
		return log
	}
	expires := r.Claims.Expiry(stopwatch.Record{Key: dead,
		Version:   stopwatch.ClaimVersion(*log.Claimant, *log.ClaimedMs, record.Lease.Writer),
		ExpiresMs: arith.SatAddU64(*log.ClaimedMs, ClaimTTLMs)}, nowMs)
	judged := log.Clone()
	judged.ClaimedMs = new(arith.SatSubU64(max(expires, nowMs), ClaimTTLMs))
	return judged
}

func (r *Recoverer) formerClaim(log *logtier.LogRecord) bool {
	claimant, ok := claimantOf(log)
	return ok && claimant.Node() == r.Node && claimant.Run() != r.self.Run() && r.Former(claimant.Run())
}

func (c *claim) beat(ctx context.Context) error {
	if c.clock.Now()-c.beaten < heartbeat {
		return nil
	}
	current, found, err := outcome.Get(c.records.Read(ctx, c.dead))
	if err != nil {
		return err
	}
	if found {
		refreshed, ours := refreshClaim(&current.Log, c.self, c.clock.WallMs())
		if !ours {
			return c.lost()
		}
		if _, err := outcome.Accepted(c.records.WriteDead(ctx, c.dead, current, refreshed)); err != nil {
			return err
		}
		c.refreshed = true
	}
	c.beaten = c.clock.Now()
	return nil
}

func (c *claim) check(ctx context.Context) error {
	current, found, err := outcome.Get(c.records.Read(ctx, c.dead))
	if err != nil {
		return err
	}
	if !found || !claimedBy(&current.Log, c.self) {
		return c.lost()
	}
	return nil
}

var errTakenOver = errors.New("was taken over by another node")

func (c *claim) lost() error {
	return fmt.Errorf("node-log recovery for %s %w", c.dead, errTakenOver)
}

func await[T any](ctx context.Context, held *claim, answers <-chan T) (T, error) {
	var none T
	for {
		var due <-chan time.Time
		stop := func() bool { return true }
		if held != nil {
			due, stop = held.clock.NewTimer(held.beaten + heartbeat - held.clock.Now())
		}
		select {
		case answer := <-answers:
			stop()
			return answer, nil
		case <-ctx.Done():
			stop()
			return none, ctx.Err()
		case <-due:
			if err := held.beat(ctx); err != nil {
				return none, err
			}
		}
	}
}

func during[R any](ctx context.Context, held *claim, work func(context.Context) (R, error)) (R, error) {
	type answer struct {
		value R
		err   error
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	answers := make(chan answer, 1)
	ended := make(chan struct{})
	go func() {
		defer close(ended)
		value, err := work(ctx)
		answers <- answer{value, err}
	}()
	got, err := await(ctx, held, answers)
	cancel()
	<-ended
	if err != nil {
		return got.value, err
	}
	return got.value, got.err
}

type mode struct {
	waits   bool
	watches bool
}

var (
	sweeping   = mode{}
	watching   = mode{watches: true}
	requesting = mode{waits: true}
	booting    = mode{waits: true, watches: true}
)

type standing uint8

const (
	claimed standing = iota
	settled
	moved
)

func (r *Recoverer) claimRecovery(ctx context.Context, dead string, how mode) (standing, error) {
	prior, found, err := outcome.Get(r.Records.Read(ctx, dead))
	if err != nil {
		return settled, err
	}
	if !found || prior.Log.State == logtier.LogStateSealed {
		r.overTurn(dead)
	}
	if !found {
		return settled, nil
	}
	now := r.Clock.WallMs()
	if expires := r.expires(prior.Lease); expires > now {
		return settled, fmt.Errorf("refusing to fence %s: its lease is live again (expires in %dms)", dead, expires-now)
	}
	judged := r.judgedClaim(dead, prior, now)
	var next logtier.LogRecord
	switch staleMs := ClaimTTLMs; {
	case prior.Log.State == logtier.LogStateSealed:
		return settled, nil
	case prior.Log.State == logtier.LogStateOpen:
		next, _ = startClaim(&prior.Log, r.self, now)
	case claimedBy(&prior.Log, r.self):
		return claimed, nil
	case r.formerClaim(&prior.Log):
		next, _ = takeOverClaim(&prior.Log, r.self, now, 0)
		r.Log.Info("taking over the recovery claim of this node's former run", "dead", dead, "former", *prior.Log.Claimant)
	case logtier.RecoveryClaimLive(&judged, now, staleMs):
		r.pause(dead, &judged, now)
		if !how.waits {
			r.Log.Info("another node is recovering this log", "dead", dead, "claimant", *prior.Log.Claimant)
			return settled, nil
		}
		return r.waitBehind(ctx, dead, *prior.Log.Claimant)
	default:
		if left, why := r.pause(dead, &judged, now); left > 0 && how != booting && !r.holderIsGone(ctx, &prior.Log, now) {
			decided(ctx, "nodelog.takeover.claim.paused", "this node had the claim and got nowhere", slog.String("dead", dead),
				slog.Int64("left_ms", left.Milliseconds()), slog.String("last", why))
			return settled, &pausedError{dead: dead, left: left, why: why}
		}
		next, _ = takeOverClaim(&judged, r.self, now, staleMs)
		stale := "none"
		if prior.Log.Claimant != nil {
			stale = *prior.Log.Claimant
		}
		r.Log.Warn("taking over a stale recovery claim",
			"dead", dead, "stale_claimant", stale)
	}
	applied, err := outcome.Accepted(r.Records.WriteDead(ctx, dead, prior, next))
	if err != nil {
		return settled, err
	}
	if !applied {
		return moved, nil
	}
	r.newSilences(dead)
	return claimed, nil
}

func (r *Recoverer) waitBehind(ctx context.Context, dead, claimant string) (standing, error) {
	started := r.Clock.Now()
	reported := started
	for {
		if err := sleep(ctx, r.Clock, claimPoll); err != nil {
			return settled, err
		}
		current, found, err := outcome.Get(r.Records.Read(ctx, dead))
		if err != nil || !found || current.Log.State == logtier.LogStateSealed {
			return settled, err
		}
		now := r.Clock.WallMs()
		if judged := r.judgedClaim(dead, current, now); !logtier.RecoveryClaimLive(&judged, now, ClaimTTLMs) {
			return moved, nil
		}
		if now := r.Clock.Now(); now-reported >= waitReport {
			reported = now
			r.Log.Info("waiting behind another node's live recovery",
				slog.String("dead", dead), slog.String("claimant", claimant),
				slog.Int64("waited_ms", (now-started).Milliseconds()))
		}
	}
}
