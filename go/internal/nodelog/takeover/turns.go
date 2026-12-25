package takeover

import (
	"context"
	"fmt"
	"hash/fnv"
	"log/slog"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/logtier"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
	"github.com/Cell-Objects/mitosis-go/go/internal/trace"
)

const (
	firstPause   = 2 * 30 * time.Second
	longestPause = 4 * time.Minute
)

type turnOf struct {
	tried bool
	lost  int
	until time.Duration
	why   string
}

type pausedError struct {
	dead, why string
	left      time.Duration
}

func (e *pausedError) Error() string {
	return fmt.Sprintf("node-log recovery for %s is left to other nodes for %s, because this node got nowhere: %s",
		e.dead, e.left.Round(time.Second), e.why)
}

func (r *Recoverer) refusedTurn(session string, why error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.turns == nil {
		r.turns = map[string]*turnOf{}
	}
	mine := r.turns[session]
	if mine == nil {
		mine = &turnOf{}
		r.turns[session] = mine
	}
	mine.tried, mine.why = true, why.Error()
}

func (r *Recoverer) overTurn(session string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.turns, session)
}

func (r *Recoverer) pause(session string, log *logtier.LogRecord, wallMs uint64) (left time.Duration, why string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	mine, now := r.turns[session], r.Clock.Now()
	if mine == nil {
		return 0, ""
	}
	if mine.tried {
		mine.tried = false
		pause := min(firstPause<<min(mine.lost, 8), longestPause)
		mix := fnv.New32a()
		_, _ = fmt.Fprint(mix, r.Node, " ", session, " ", mine.lost)
		since := now
		if log.ClaimedMs != nil && *log.ClaimedMs < wallMs {
			since -= time.Duration(min(wallMs-*log.ClaimedMs, uint64(longestPause/time.Millisecond))) * time.Millisecond
		}
		mine.until = since + pause + pause/2*time.Duration(mix.Sum32()%1000)/1000
		mine.lost++
	}
	return max(mine.until-now, 0), mine.why
}

func (r *Recoverer) holderIsGone(ctx context.Context, log *logtier.LogRecord, now uint64) bool {
	if log.Claimant == nil {
		return false
	}
	node := *log.Claimant
	claimant, session := claimantOf(log)
	if session {
		node = claimant.Node()
	}
	lease, known, err := outcome.Get(r.Members.ReadNodeLease(ctx, node))
	switch {
	case err != nil:
		return false
	case !known:
		return true
	case session && lease.Generation != claimant.Run().String():
		return lease.Returning == nil || lease.Returning.Run != claimant.Run()
	}
	return r.expires(lease) < now
}

func (r *Recoverer) giveBack(ctx context.Context, held *claim) {
	if !held.refreshed {
		return
	}
	current, found, err := outcome.Get(r.Records.Read(ctx, held.dead))
	given := false
	if err == nil && found && claimedBy(&current.Log, r.self) {
		next := current.Log.Clone()
		next.ClaimedMs = nil
		given, err = outcome.Accepted(r.Records.WriteDead(ctx, held.dead, current, next))
	}
	decided(ctx, "nodelog.takeover.claim.given_back", "a refused pass had refreshed it", slog.String("dead", held.dead),
		slog.Bool("given", given), trace.Err(err))
}
