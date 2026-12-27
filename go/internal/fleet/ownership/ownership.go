package ownership

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/bucket"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/records"
	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/parts"
	"github.com/Cell-Objects/mitosis-go/go/internal/trace"
)

type Bucket interface {
	Lookup(ctx context.Context, key string) outcome.Read[[]byte]
	PutCAS(ctx context.Context, key string, body []byte, condition bucket.Precondition) outcome.Write
	ListAny(ctx context.Context, prefix string) (bool, error)
}

type Options struct {
	Bucket      Bucket `required:"the owner records"`
	Node        string
	MonoMs      func() uint64 `required:"times how long a lost record is held"`
	Logger      *slog.Logger
	LeaseIsOurs func(ctx context.Context) bool `optional:"only a node that holds no objects gives up what it owns"`
}

type Store struct {
	bucket      Bucket
	node        string
	leaseIsOurs func(ctx context.Context) bool
	logger      *slog.Logger
	lost        lostRecords
}

func New(o Options) *Store {
	parts.Must(o)
	if o.Logger == nil {
		o.Logger = slog.Default()
	}
	return &Store{bucket: o.Bucket, node: o.Node, leaseIsOurs: o.LeaseIsOurs, logger: o.Logger, lost: lostRecords{monoMs: o.MonoMs}}
}

var ErrRecordLost = errors.New("ownership record lost")

var (
	errNoRecord = errors.New("the cell has no ownership record")
	errNotOurs  = errors.New("the record no longer names this node at this epoch")
	errLate     = errors.New("the answer arrived after the caller's deadline")
	errLTXFound = errors.New("a first claim found log objects of the cell")
)

func (s *Store) Read(ctx context.Context, cell string) outcome.Read[core.OwnerRecord] {
	var stored outcome.Found[[]byte]
	switch read := s.bucket.Lookup(ctx, records.OwnerKey(cell)).(type) {
	case outcome.Found[[]byte]:
		stored = read
	case outcome.Absent[[]byte]:
		if trace.Fleet.On() {
			trace.Fleet.Event(ctx, "fleet.ownership.read", trace.Cell(cell), trace.Outcome("absent"))
		}
		return outcome.Absent[core.OwnerRecord]{}
	case outcome.Failed[[]byte]:
		if trace.Fleet.On() {
			trace.Fleet.Event(ctx, "fleet.ownership.read", trace.Cell(cell), trace.Outcome("failed"), trace.Err(read.Err))
		}
		return outcome.Failed[core.OwnerRecord]{Err: read.Err}
	}
	owner, err := records.DecodeOwner(stored.Value)
	if err != nil {
		if trace.Fleet.On() {
			trace.Fleet.Event(ctx, "fleet.ownership.read", trace.Cell(cell), trace.Outcome("undecodable"), trace.Err(err))
		}
		return outcome.Failed[core.OwnerRecord]{Err: fmt.Errorf("decode %s: %w", records.OwnerKey(cell), err)}
	}
	record := core.OwnerRecord{Epoch: owner.Epoch, Etag: stored.Token}
	if owner.Node != "" {
		record.Node = option.Some(owner.Node)
	}
	if trace.Fleet.On() {
		trace.Fleet.Event(ctx, "fleet.ownership.read", trace.Cell(cell), trace.Epoch(owner.Epoch), trace.Outcome("found"),
			slog.String("owner", owner.Node), slog.Bool("owned", owner.Node != ""), slog.String("cas", stored.Token))
	}
	return outcome.Found[core.OwnerRecord]{Value: record, Token: stored.Token}
}

func (s *Store) GiveUp(ctx context.Context, cell string) {
	if s.leaseIsOurs == nil {
		return
	}
	record, found, err := outcome.Get(s.Read(ctx, cell))
	if err != nil {
		s.notGivenUp(ctx, cell, err)
		return
	}
	if !found || record.Node != option.Some(s.node) {
		return
	}
	if !s.leaseIsOurs(ctx) {
		return
	}
	result := s.write(ctx, cell, records.Owner{Epoch: record.Epoch}, bucket.IfToken(record.Etag))
	if err := outcome.WriteErr(result); err != nil {
		s.notGivenUp(ctx, cell, err)
		return
	}
	s.logger.InfoContext(ctx, "an object that this server's last run held is given up, because this run holds no objects; the next server that is asked opens it",
		"event", "ownership_given_up", "cell", cell, "epoch", record.Epoch)
}

func (s *Store) notGivenUp(ctx context.Context, cell string, err error) {
	s.logger.WarnContext(ctx, "an object that this server's last run held could perhaps not be given up; this is tried again when somebody asks for the object",
		"event", "ownership_give_up_failed", "cell", cell, logline.Error(err))
}

func (s *Store) ReadForClaim(ctx context.Context, cell string) outcome.Read[core.OwnerRecord] {
	if s.lost.held(cell) {
		if trace.Fleet.On() {
			trace.Fleet.Event(ctx, "fleet.ownership.read_for_claim", trace.Cell(cell), trace.Outcome("lost_held"))
		}
		return outcome.Failed[core.OwnerRecord]{Err: fmt.Errorf("%w: %s", ErrRecordLost, cell)}
	}
	result := s.Read(ctx, cell)
	record, found, err := outcome.Get(result)
	if s.leaseIsOurs != nil && found && record.Node == option.Some(s.node) {
		s.GiveUp(ctx, cell)
		result = s.Read(ctx, cell)
		_, found, err = outcome.Get(result)
	}
	if err != nil || found {
		return result
	}
	exists, err := s.bucket.ListAny(ctx, records.CellLTXPrefix(cell))
	if err != nil || !exists {
		if trace.Fleet.On() {
			outcome := "new_cell"
			if err != nil {
				outcome = "listing_failed"
			}
			trace.Fleet.Event(ctx, "fleet.ownership.read_for_claim", trace.Cell(cell), trace.Outcome(outcome), trace.Err(err))
		}
		return outcome.FromLookup(core.OwnerRecord{}, false, err)
	}
	result = s.Read(ctx, cell)
	if _, found, err = outcome.Get(result); err != nil || found {
		if trace.Fleet.On() {
			trace.Fleet.Event(ctx, "fleet.ownership.read_for_claim", trace.Cell(cell), trace.Outcome("second_read_decides"),
				slog.Bool("found", found), trace.Err(err))
		}
		return result
	}
	if trace.Fleet.On() {
		trace.Fleet.Event(ctx, "fleet.ownership.read_for_claim", trace.Cell(cell), trace.Outcome("lost_detected"),
			slog.Int("hold_ms", LostRecordHoldMs))
	}
	s.logger.ErrorContext(ctx, "ownership record lost: the cell has log objects and no record; refusing to claim it as new. See the ownership record repair in docs/guarantees.md",
		"cell", cell, "hold_ms", LostRecordHoldMs)
	s.lost.hold(cell)
	return outcome.Failed[core.OwnerRecord]{Err: fmt.Errorf("%w: %s", ErrRecordLost, cell)}
}

func (s *Store) Claim(ctx context.Context, cell string, guard core.CasGuard, epoch uint64) outcome.Write {
	condition := bucket.IfAbsent()
	if match, ok := guard.(core.CasGuardMatch); ok {
		condition = bucket.IfToken(match.Etag)
	} else {
		shipped, err := s.bucket.ListAny(ctx, records.CellLTXPrefix(cell))
		if err != nil {
			if trace.Fleet.On() {
				trace.Fleet.Event(ctx, "fleet.ownership.claim.refused", trace.Cell(cell), trace.Epoch(epoch), trace.Outcome("listing_failed"), trace.Err(err))
			}
			return outcome.NotApplied{Err: fmt.Errorf("check %s for LTX before a first claim: %w", cell, err)}
		}
		if shipped {
			if trace.Fleet.On() {
				trace.Fleet.Event(ctx, "fleet.ownership.claim.refused", trace.Cell(cell), trace.Epoch(epoch), trace.Outcome("ltx_found"))
			}
			return outcome.Rejected{Err: errLTXFound}
		}
	}
	return s.write(ctx, cell, records.Owner{Node: s.node, Epoch: epoch}, condition)
}

func (s *Store) Release(ctx context.Context, cell string, epoch uint64) outcome.Write {
	result := s.Read(ctx, cell)
	current, found, err := outcome.Get(result)
	if err != nil {
		return outcome.NotApplied{Err: err}
	}
	switch {
	case !found:
		if trace.Fleet.On() {
			trace.Fleet.Event(ctx, "fleet.ownership.release.refused", trace.Cell(cell), trace.Epoch(epoch), trace.Outcome("no_record"))
		}
		return outcome.Rejected{Err: errNoRecord}
	case current.Node != option.Some(s.node) || current.Epoch != epoch:
		if trace.Fleet.On() {
			trace.Fleet.Event(ctx, "fleet.ownership.release.refused", trace.Cell(cell), trace.Epoch(epoch), trace.Outcome("not_ours"),
				slog.Any("record_owner", current.Node), slog.Uint64("record_epoch", current.Epoch))
		}
		return outcome.Rejected{Err: errNotOurs}
	}
	return s.write(ctx, cell, records.Owner{Epoch: epoch}, bucket.IfToken(current.Etag))
}

func (s *Store) write(ctx context.Context, cell string, owner records.Owner, condition bucket.Precondition) outcome.Write {
	result := s.bucket.PutCAS(ctx, records.OwnerKey(cell), records.Encode(owner), condition)
	token, applied := outcome.Landed(result)
	if applied && ctx.Err() != nil {
		if trace.Fleet.On() {
			trace.Fleet.Event(ctx, "fleet.ownership.write", trace.Cell(cell), trace.Epoch(owner.Epoch), slog.String("owner", owner.Node),
				trace.Outcome("late_applied_as_ambiguous"), slog.String("cas", token), trace.Err(context.Cause(ctx)))
		}
		return outcome.Ambiguous{Err: fmt.Errorf("write %s: %w", records.OwnerKey(cell), errLate)}
	}
	if trace.Fleet.On() {
		trace.Fleet.Event(ctx, "fleet.ownership.write", trace.Cell(cell), trace.Epoch(owner.Epoch), slog.String("owner", owner.Node),
			trace.Outcome(outcome.WriteName(result)), slog.String("cas", token), trace.Err(outcome.WriteErr(result)))
	}
	return result
}

func ClaimResult(r outcome.Write) option.Result[core.CasOutcome, core.Failure] {
	return coreResult(r, core.FailureAmbiguous)
}

func ReleaseResult(r outcome.Write) option.Result[core.CasOutcome, core.Failure] {
	return coreResult(r, core.FailureDefinite)
}

func coreResult(r outcome.Write, failure core.Failure) option.Result[core.CasOutcome, core.Failure] {
	switch r.(type) {
	case outcome.Applied:
		return option.Ok[core.Failure](core.CasOutcomeApplied)
	case outcome.Rejected:
		return option.Ok[core.Failure](core.CasOutcomeRejected)
	case outcome.NotApplied, outcome.Ambiguous:
	}
	return option.Err[core.CasOutcome](failure)
}
