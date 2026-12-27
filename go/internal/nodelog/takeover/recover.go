package takeover

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/place"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/records"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/stopwatch"
	"github.com/Cell-Objects/mitosis-go/go/internal/logtier"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/parts"
	"github.com/Cell-Objects/mitosis-go/go/internal/testhooks"
	"github.com/Cell-Objects/mitosis-go/go/internal/trace"
)

const (
	gatherWindow      = 512 << 20
	uploadConcurrency = 32
	passes            = 5
	sealTries         = 3
)

type Config struct {
	Node, Session string

	Bucket    Bucket      `required:"the bundles of saves"`
	Records   Records     `required:"the log records in the leases"`
	Leases    RawLeases   `required:"seals the lease of a dead node that opened no log, so that a late one can't"`
	Members   Members     `required:"says which followers are gone for good"`
	Followers Followers   `required:"fetches the copies the followers hold"`
	Cells     Cells       `required:"says what the bucket holds of a cell, and uploads the rest"`
	Bundles   BundleIndex `required:"knows which saves a bundle in the bucket holds"`
	Facets    NewFacets   `required:"knows the rooms whose list of facets may be lost with a bundle, so that no sweep deletes what the list named"`
	Clock     Clock       `required:"judges how long a follower has been silent"`

	Former func(place.Run) bool `required:"a claim left by this node's own former run would wait 30 s to go stale, and look like another node's"`

	Judge func(lease records.NodeLease, nowMs uint64) uint64 `required:"judges another node's lease by this node's stopwatch; stopwatch.AsWritten's Judge for the comparison with the Rust reference"`

	Claims *stopwatch.Watch `required:"judges other nodes' claims by this node's stopwatch; stopwatch.AsWritten for the comparison with the Rust reference"`

	GatherWindow uint64
	Log          *slog.Logger
}

type Recoverer struct {
	Config
	self place.Session

	mu      sync.Mutex
	flights map[string]*flight

	predecessorsClean atomic.Bool

	swept     latch
	declared  latch
	lostOf    map[string][]string
	truncates bool

	silences map[string]silence
	quiet    map[string]time.Duration
	turns    map[string]*turnOf
	warned   map[string]time.Duration

	gcTurn  turn
	gcAfter string
}

func New(config Config) *Recoverer {
	parts.Must(config)
	self, ok := place.ParseSession(config.Session)
	if !ok || self.Node() != config.Node {
		panic(fmt.Sprintf("takeover: the session %q is not a run of the node %q", config.Session, config.Node))
	}
	if config.GatherWindow == 0 {
		config.GatherWindow = gatherWindow
	}
	if config.Log == nil {
		config.Log = slog.Default()
	}
	return &Recoverer{Config: config, self: self, flights: map[string]*flight{}, lostOf: map[string][]string{}, gcTurn: make(turn, 1),
		truncates: truncateAfterDeclaredLoss}
}

func NoFormerRuns(place.Run) bool { return false }

type turn chan struct{}

func (t turn) lock(ctx context.Context) error {
	select {
	case t <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (t turn) tryLock() bool {
	select {
	case t <- struct{}{}:
		return true
	default:
		return false
	}
}

func (t turn) unlock() { <-t }

type latch struct {
	mu  sync.Mutex
	set map[string]bool
}

func (l *latch) has(key string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.set[key]
}

func (l *latch) add(key string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.set[key] {
		return false
	}
	if l.set == nil {
		l.set = map[string]bool{}
	}
	l.set[key] = true
	return true
}

type flight struct {
	turn
	users int
}

func (r *Recoverer) Recover(ctx context.Context, dead string) error {
	if err := r.recoverAs(ctx, dead, sweeping); !errors.Is(err, errBusy) {
		return err
	}
	return nil
}

var errBusy = errors.New("this node is already recovering the log")

func (r *Recoverer) recoverAs(ctx context.Context, dead string, how mode) (err error) {
	ctx, sp := span(ctx, "nodelog.takeover.recover", slog.String("dead", dead), slog.Bool("waits", how.waits), slog.Bool("watches", how.watches))
	defer func() { sp.End(trace.Err(err)) }()
	r.mu.Lock()
	shared := r.flights[dead]
	if shared == nil {
		shared = &flight{turn: make(turn, 1)}
		r.flights[dead] = shared
	}
	shared.users++
	r.mu.Unlock()
	defer func() {
		r.mu.Lock()
		defer r.mu.Unlock()
		if shared.users--; shared.users == 0 {
			delete(r.flights, dead)
		}
	}()

	switch {
	case how == sweeping:
		if !shared.tryLock() {
			r.Log.Info("this node is already recovering the log", "dead", dead)
			decided(ctx, "nodelog.takeover.recover.skip", "this node is already recovering the log", slog.String("dead", dead))
			return errBusy
		}
	case !how.waits:
		turn, done := context.WithTimeout(ctx, watchTurn)
		err := shared.lock(turn)
		done()
		if err != nil {
			return cmp.Or(ctx.Err(), errBusy)
		}
	default:
		if err := shared.lock(ctx); err != nil {
			return err
		}
	}
	defer shared.unlock()

	for pass := range passes {
		at, err := r.claimRecovery(ctx, dead, how)
		decided(ctx, "nodelog.takeover.claim", "claim attempt", slog.String("dead", dead), slog.Int("pass", pass),
			slog.String("standing", at.String()), trace.Err(err))
		if err != nil || at == settled {
			return err
		}
		if at == moved {
			continue
		}
		done, err := r.recoverClaimed(ctx, dead, pass, how)
		if err != nil || done {
			return err
		}
	}
	return fmt.Errorf("node-log recovery for %s lost every CAS race", dead)
}

func (r *Recoverer) recoverClaimed(ctx context.Context, dead string, pass int, how mode) (done bool, err error) {
	held := r.newClaim(dead)
	held.glance = !how.waits
	testhooks.Pause("recover.claimed", dead, func() string { return fmt.Sprintf("dead=%s boot=%t", dead, how == booting) })
	current, found, err := outcome.Get(r.Records.Read(ctx, dead))
	if err != nil || !found || current.Log.State == logtier.LogStateSealed {
		return true, err
	}
	started, now := r.Clock.Now(), r.Clock.WallMs()
	evidence, err := r.askMembers(ctx, held, current, now, nil)
	for until := started + watchLimit(evidence.grace); err == nil && how.watches && r.Clock.Now() < until; {
		refused := evidence.refuses(current)
		if refused == nil || !refused.worthWatching() {
			break
		}
		if err := r.watch(ctx, held, refused, until); err != nil {
			return false, err
		}
		now = r.Clock.WallMs()
		evidence, err = r.askMembers(ctx, held, current, now, refused.silent)
	}
	if err != nil {
		return false, err
	}
	testhooks.Pause("recover.sealed_members", "", func() string { return "dead=" + dead })
	membersTook := r.Clock.Now() - started

	decided(ctx, "nodelog.takeover.evidence", "members asked", slog.String("dead", dead), trace.Epoch(current.Log.Epoch),
		slog.Int("witnesses", evidence.witnesses), slog.Int("undecided", evidence.undecided), slog.Int("rows", len(evidence.rows)),
		slog.Bool("may_have_fleet_acks", current.mayHaveFleetAcks()), slog.Any("ensemble", current.Log.Ensemble.Keys()))
	var loss *lossPass
	if evidence.witnesses == 0 && current.mayHaveFleetAcks() && current.Log.Ensemble.Len() > 0 {
		if refused := evidence.refuses(current); refused != nil {
			if how != sweeping || !refused.worthWatching() {
				r.refusedTurn(dead, refused)
				r.giveBack(ctx, held)
			}
			return false, refused
		}
		var again bool
		if again, err = r.declaredBefore(ctx, held, evidence.rows, current.Log.Epoch); err != nil {
			return false, err
		}
		if err := held.check(ctx); err != nil {
			return false, err
		}
		var word string
		if word, err = r.lastWord(ctx, held, evidence.gone); err != nil {
			return false, err
		}
		if word != "" {
			refused := &refusal{text: fmt.Sprintf("node-log recovery for %s declares no loss: %s", dead, word), others: 1, grace: evidence.grace}
			r.refusedTurn(dead, refused)
			r.giveBack(ctx, held)
			return false, refused
		}
		if err := r.declareEpochLoss(ctx, dead, current.Log, current.places(), now); err != nil {
			return false, err
		}
		loss = newLossPass(dead, current.Log.Epoch)
		loss.record, loss.again = lossKey(dead, current.Log.Epoch), again
		defer func() {
			if errors.Is(err, errTakenOver) {
				r.disownLoss(ctx, dead, current.Log.Epoch, now)
			}
		}()
	}
	folded, err := r.foldSession(ctx, held, current.Log.Epoch, evidence.rows, loss)
	if err != nil {
		return false, err
	}
	testhooks.Pause("recover.folded", "", func() string { return fmt.Sprintf("dead=%s rows=%d", dead, folded.rows) })
	if loss == nil && r.truncates && folded.dropped == 0 {
		r.supersedeDropped(ctx, dead, current.Log.Epoch)
		if folded.damaged == 0 {
			r.supersedeLoss(ctx, dead, current.Log.Epoch)
		}
	}
	var gone []silentMember
	if loss != nil {
		gone = evidence.gone
	}
	sealed, err := r.seal(ctx, held, current.Log.Tiered, gone)
	decided(ctx, "nodelog.takeover.seal", "seal after the fold", slog.String("dead", dead), slog.String("standing", sealed.String()),
		slog.Int("rows", folded.rows), slog.Int("bundles", folded.bundles), slog.Int("damaged", folded.damaged), trace.Err(err))
	if err != nil || sealed == moved {
		return false, err
	}
	if sealed == settled && loss != nil {
		r.disownLoss(ctx, dead, current.Log.Epoch, now)
	}
	if sealed == claimed {
		r.overTurn(dead)
		testhooks.Pause("recover.sealed", "", func() string { return "dead=" + dead })
		r.Log.Info("node log recovered and sealed",
			"dead", dead, "entries", folded.rows, "pass", pass,
			"members_ms", membersTook.Milliseconds(),
			"bundles_read", folded.bundles, "bundles_damaged", folded.damaged, "windows", folded.windows, "gathered_bytes", folded.bytes,
			"bundles_ms", folded.read.Milliseconds(), "upload_ms", folded.upload.Milliseconds(),
			"total_ms", (r.Clock.Now() - started).Milliseconds())
	}
	return true, nil
}

func (r *Recoverer) seal(ctx context.Context, held *claim, tiered uint64, gone []silentMember) (standing, error) {
	for range sealTries {
		current, found, err := outcome.Get(r.Records.Read(ctx, held.dead))
		if err != nil {
			return moved, err
		}
		if !found || current.Log.State == logtier.LogStateSealed {
			return settled, nil
		}
		if !claimedBy(&current.Log, r.self) {
			return moved, held.lost()
		}
		next, ok := logtier.FinishRecovery(&current.Log, tiered)
		if !ok {
			break
		}
		switch word, err := r.lastWord(ctx, held, gone); {
		case err != nil:
			return moved, err
		case word != "":
			refused := fmt.Errorf("node-log recovery for %s does not seal after a declared loss: %s", held.dead, word)
			r.refusedTurn(held.dead, refused)
			r.giveBack(ctx, held)
			return moved, refused
		}
		asked := r.Clock.Now()
		applied, err := outcome.Accepted(r.Records.WriteDead(ctx, held.dead, current, next))
		if len(gone) > 0 {
			names := make([]string, len(gone))
			for i, member := range gone {
				names[i] = member.name
			}
			decided(ctx, "nodelog.takeover.seal.after_loss", "written after the last question", slog.String("dead", held.dead),
				slog.Any("asked_last", names), slog.Int64("took_ms", (r.Clock.Now()-asked).Milliseconds()), slog.Bool("applied", applied), trace.Err(err))
		}
		if err != nil {
			return moved, err
		}
		if applied {
			return claimed, nil
		}
	}
	return moved, nil
}

type foldStats struct {
	rows, bundles, windows int
	damaged                int
	dropped                int
	bytes                  uint64
	read, upload           time.Duration
}
