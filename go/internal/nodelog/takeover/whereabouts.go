package takeover

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/place"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/records"
	"github.com/Cell-Objects/mitosis-go/go/internal/nodelog/transport"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
	"github.com/Cell-Objects/mitosis-go/go/internal/trace"
)

func (r Record) placeOf(member string) place.ID {
	if r.Lease.Log == nil {
		return place.ID{}
	}
	return r.Lease.Log.PlaceOf(member)
}

func (r Record) places() map[string]place.ID {
	if r.Lease.Log == nil || len(r.Lease.Log.Places) == 0 {
		return nil
	}
	ids := make(map[string]place.ID, len(r.Lease.Log.Places))
	for member, seen := range r.Lease.Log.Places {
		ids[member] = seen.ID
	}
	return ids
}

func (r Record) seen() map[string]place.Seen {
	if r.Lease.Log == nil {
		return nil
	}
	return r.Lease.Log.Places
}

type whereabouts struct {
	addr      string
	expiresMs uint64
	why       string
}

func (w whereabouts) oldMs(grace time.Duration) uint64 {
	if w.expiresMs == 0 {
		return 0
	}
	return saturatingAdd(w.expiresMs, uint64(grace/time.Millisecond))
}

func locate(lease records.NodeLease, found bool, want place.ID) whereabouts {
	back := lease.Returning
	returning := found && back != nil && !want.IsZero() && back.Place == want && back.Addr != ""
	switch {
	case !found:
		return whereabouts{why: "no lease: the place has none, and nobody to ask"}
	case want.IsZero():
		return whereabouts{addr: lease.Addr, expiresMs: lease.ExpiresMs, why: "the lease of its name (the log names no place)"}
	case lease.Place == want || lease.Place.IsZero():
		where := whereabouts{addr: lease.Addr, expiresMs: lease.ExpiresMs, why: "the lease of its place"}
		if lease.Place.IsZero() {
			where.why = "the lease of its name, written by the previous build"
		}
		if returning {
			where.addr, where.why = back.Addr, where.why+", at the address it returns to"
		}
		return where
	case returning:
		return whereabouts{addr: back.Addr, why: "the address it returns to; the lease is of another place"}
	}
	return whereabouts{why: "the lease is of another place " + lease.Place.String() + ": the member's place has none, and nobody to ask"}
}

func (r *Recoverer) expires(lease records.NodeLease) uint64 {
	if r.Judge == nil || lease.Node == "" {
		return lease.ExpiresMs
	}
	return r.Judge(lease, r.Clock.WallMs())
}

func (m silentMember) target() transport.Target {
	return transport.Target{Node: m.name, Addr: m.addr, Place: m.place}
}

var errNoLease = errors.New("the member's lease cannot be read")

func (r *Recoverer) relocate(ctx context.Context, member *silentMember, grace time.Duration) (read time.Duration) {
	read = r.Clock.Now()
	lease, found, err := outcome.Get(r.Members.ReadNodeLease(ctx, member.name))
	switch {
	case err != nil:
		if ctx.Err() == nil {
			member.notAsked = errors.Join(errNoLease, err)
		}
		return read
	case !found && member.place.IsZero():
		return read
	}
	lease.ExpiresMs = r.expires(lease)
	where := locate(lease, found, member.place)
	if where.addr != member.addr {
		decided(ctx, "nodelog.takeover.member.moved", where.why, trace.Peer(member.name), slog.String("place", placeText(member.place)),
			slog.String("from", member.addr), slog.String("to", where.addr))
		member.silence = silence{}
	}
	member.addr, member.leaseOldMs = where.addr, where.oldMs(grace)
	return read
}

func (r *Recoverer) askAt(ctx context.Context, session string, member *silentMember, read time.Duration) (there bool) {
	if member.addr != "" {
		return r.ask(ctx, session, member)
	}
	member.notAsked = nil
	member.silence = r.unanswered(session, member.name, "", read, r.Clock.Now())
	decided(ctx, "nodelog.takeover.member.asked", "no address of its place: its lease, read again", trace.Outcome("silent"),
		slog.String("dead", session), trace.Peer(member.name), slog.String("place", placeText(member.place)),
		slog.Int64("silent_ms", member.silence.watched.Milliseconds()), slog.Int("asks", member.silence.asks))
	return false
}
