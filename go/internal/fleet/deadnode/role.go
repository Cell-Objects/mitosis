package deadnode

import (
	"context"
	"fmt"
	"log/slog"
	"math"
	"sync"

	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/bucket"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/place"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/records"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/stopwatch"
	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/decode"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
	"github.com/Cell-Objects/mitosis-go/go/internal/trace"
)

const roleKey = "wake/waker.json"

type Role struct {
	Bucket  RoleBucket `required:"the record of who holds the role"`
	Node    string
	WallMs  func() uint64 `required:"judges whether the role has run out"`
	NoCells bool
	Logger  *slog.Logger
	Stamps  *place.Stamps    `optional:"the writes name a run drawn for them"`
	Watch   *stopwatch.Watch `required:"judges another node's hold of the role by this node's stopwatch; stopwatch.AsWritten for the comparison with the Rust reference"`

	mu             sync.Mutex
	held           bool
	givenUp        bool
	noCellsChecked bool
}

type roleLease struct {
	Node      string       `json:"node"`
	ExpiresMs int64        `json:"expires_ms"`
	Writer    place.Writer `json:"writer,omitzero"`
	HoldMs    int64        `json:"hold_ms,omitempty"`
}

func (r *Role) judged(lease roleLease, nowMs int64) roleLease {
	if r.Watch.Written() {
		return lease
	}
	expires := uint64(max(lease.ExpiresMs, 0))
	lease.ExpiresMs = int64(min(r.Watch.Expiry(stopwatch.Record{Key: roleKey,
		Version: stopwatch.HolderVersion(lease.Node, lease.Writer, expires), ExpiresMs: expires,
		HoldMs: uint64(max(lease.HoldMs, 0))}, uint64(max(nowMs, 0))), math.MaxInt64))
	return lease
}

func decodeRole(body []byte) (lease roleLease, err error) {
	if err := decode.Into(body, &lease, decode.Open); err != nil {
		return roleLease{}, fmt.Errorf("decode %s: %w", roleKey, err)
	}
	return lease, nil
}

func (r *Role) Hold(ctx context.Context, ttlMs int64) bool {
	r.mu.Lock()
	givenUp, noCells, check := r.givenUp, r.NoCells, r.NoCells && !r.noCellsChecked
	r.noCellsChecked = r.noCellsChecked || noCells
	r.mu.Unlock()
	if givenUp || noCells {
		if check {
			r.release(ctx, "no_cells")
		}
		if trace.Fleet.On() {
			reason := "draining"
			if noCells {
				reason = "no_cells"
			}
			trace.Fleet.Event(ctx, "fleet.deadnode.role", trace.Outcome("not_taken"), slog.String("reason", reason))
		}
		return false
	}
	held := r.hold(ctx, ttlMs)
	r.noteHeld(held, ttlMs)
	return held
}

func (r *Role) Idle() bool {
	if r == nil {
		return false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.NoCells || r.givenUp
}

func (r *Role) GiveUp(ctx context.Context) {
	r.mu.Lock()
	r.givenUp = true
	r.mu.Unlock()
	r.release(ctx, "draining")
}

const releaseAttempts = 3

func (r *Role) release(ctx context.Context, reason string) {
	var err error
	did := "not_held"
	for range releaseAttempts {
		var body []byte
		var token string
		var found bool
		body, token, found, err = outcome.GetVersion(lookupRole(ctx, r.Bucket, roleKey))
		if err != nil {
			did = "read_failed"
			break
		}
		var lease roleLease
		if found {
			lease, err = decodeRole(body)
		}
		now := int64(r.WallMs())
		if !found || err != nil || lease.Node != r.Node || r.judged(lease, now).ExpiresMs <= now {
			if did != "not_held" {
				did = "moved_on"
			}
			break
		}
		result := r.Bucket.PutCAS(ctx, roleKey, records.Encode(roleLease{Node: r.Node, ExpiresMs: 0, Writer: r.stamp()}),
			bucket.IfToken(token))
		did, err = "write_"+outcome.WriteName(result), outcome.WriteErr(result)
		lost := false
		switch result.(type) {
		case outcome.Applied:
			did = "released"
		case outcome.Rejected:
			lost = true
		case outcome.NotApplied, outcome.Ambiguous:
		}
		if !lost {
			break
		}
	}
	r.mu.Lock()
	r.held = false
	r.mu.Unlock()
	if trace.Fleet.On() {
		trace.Fleet.Event(ctx, "fleet.deadnode.role.release", trace.Outcome(did), slog.String("reason", reason), trace.Err(err))
	}
	if did == "not_held" {
		return
	}
	attrs := []any{"event", "waker_role_released", "node", r.Node, "reason", reason, "outcome", did}
	if err != nil {
		attrs = append(attrs, logline.Error(err))
	}
	r.logger().InfoContext(ctx, "gave the waker role back", attrs...)
}

func (r *Role) noteHeld(held bool, ttlMs int64) {
	r.mu.Lock()
	was := r.held
	r.held = held
	r.mu.Unlock()
	switch {
	case held && !was:
		r.logger().Info("took the waker role", "event", "waker_role_taken", "node", r.Node, "ttl_ms", ttlMs)
	case !held && was:
		r.logger().Info("no longer holds the waker role", "event", "waker_role_lost", "node", r.Node)
	}
}

func (r *Role) logger() *slog.Logger {
	if r.Logger == nil {
		return slog.Default()
	}
	return r.Logger
}

func (r *Role) hold(ctx context.Context, ttlMs int64) bool {
	now := int64(r.WallMs())
	condition := bucket.IfAbsent()
	switch prior := lookupRole(ctx, r.Bucket, roleKey).(type) {
	case outcome.Found[[]byte]:
		body, token := prior.Value, prior.Token
		lease, damaged := decodeRole(body)
		lease = r.judged(lease, now)
		if lease.Node != r.Node && lease.ExpiresMs > now {
			if trace.Fleet.On() {
				trace.Fleet.Event(ctx, "fleet.deadnode.role", trace.Outcome("held_by_other"), slog.String("holder", lease.Node),
					slog.Int64("holder_expires_ms", lease.ExpiresMs), slog.Int64("now_ms", now))
			}
			return false
		}
		if trace.Fleet.On() {
			trace.Fleet.Event(ctx, "fleet.deadnode.role.claimable", slog.String("holder", lease.Node), slog.Bool("decoded", damaged == nil),
				slog.Int64("holder_expires_ms", lease.ExpiresMs), slog.Int64("now_ms", now), trace.Err(damaged))
		}
		condition = bucket.IfToken(token)
	case outcome.Absent[[]byte]:
	case outcome.Failed[[]byte]:
		if trace.Fleet.On() {
			trace.Fleet.Event(ctx, "fleet.deadnode.role.read_failed", trace.Err(prior.Err))
		}
	}
	body := records.Encode(roleLease{Node: r.Node, ExpiresMs: now + ttlMs, Writer: r.stamp(), HoldMs: ttlMs})
	result := r.Bucket.PutCAS(ctx, roleKey, body, condition)
	switch result.(type) {
	case outcome.Applied:
		if trace.Fleet.On() {
			trace.Fleet.Event(ctx, "fleet.deadnode.role", trace.Outcome("held"), slog.Int64("expires_ms", now+ttlMs),
				slog.Int64("now_ms", now))
		}
		return true
	case outcome.Rejected:
		held := r.stillHeld(ctx)
		if trace.Fleet.On() {
			did := "lost_race"
			if held {
				did = "held_after_collision"
			}
			trace.Fleet.Event(ctx, "fleet.deadnode.role", trace.Outcome(did), slog.Int64("now_ms", now))
		}
		return held
	case outcome.NotApplied, outcome.Ambiguous:
	}
	if trace.Fleet.On() {
		trace.Fleet.Event(ctx, "fleet.deadnode.role", trace.Outcome("write_"+outcome.WriteName(result)), slog.Int64("now_ms", now),
			trace.Err(outcome.WriteErr(result)))
	}
	return false
}

func (r *Role) stillHeld(ctx context.Context) bool {
	body, _, found, err := outcome.GetVersion(lookupRole(ctx, r.Bucket, roleKey))
	if err != nil || !found {
		return false
	}
	lease, err := decodeRole(body)
	if err != nil && trace.Fleet.On() {
		trace.Fleet.Event(ctx, "fleet.deadnode.role.read_failed", trace.Err(err))
	}
	now := int64(r.WallMs())
	return err == nil && lease.Node == r.Node && r.judged(lease, now).ExpiresMs > now
}

type RoleBucket interface {
	Lookup(ctx context.Context, key string) outcome.Read[[]byte]
	PutCAS(ctx context.Context, key string, body []byte, condition bucket.Precondition) outcome.Write
}

func lookupRole(ctx context.Context, b RoleBucket, key string) outcome.Read[[]byte] {
	read := b.Lookup(ctx, key)
	if trace.Fleet.On() {
		trace.Fleet.Event(ctx, "fleet.deadnode.role.lookup", trace.Answer(read, slog.String("key", key))...)
	}
	return read
}

func (r *Role) stamp() place.Writer {
	r.mu.Lock()
	if r.Stamps == nil {
		r.Stamps = place.OwnStamps()
	}
	stamps := r.Stamps
	r.mu.Unlock()
	return stamps.Next()
}
