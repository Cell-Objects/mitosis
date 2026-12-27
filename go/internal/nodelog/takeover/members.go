package takeover

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/place"
	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
	"github.com/Cell-Objects/mitosis-go/go/internal/logtier"
	"github.com/Cell-Objects/mitosis-go/go/internal/nodelog/transport"
	"github.com/Cell-Objects/mitosis-go/go/internal/nodelog/wire"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/decisions"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
	"github.com/Cell-Objects/mitosis-go/go/internal/trace"
)

type rowKey struct {
	cell        string
	epoch, txid uint64
}

type rows map[rowKey][]byte

type evidence struct {
	dead      string
	witnesses int
	undecided int
	silent    []silentMember
	gone      []silentMember
	grace     time.Duration
	why       map[string]string
	rows      rows
}

func (e *evidence) refuses(record Record) *refusal {
	if e.witnesses > 0 || e.undecided == 0 || !record.mayHaveFleetAcks() || record.Log.Ensemble.Len() == 0 {
		return nil
	}
	return &refusal{
		text: fmt.Sprintf("node-log recovery for %s: no complete true witness among %v and %d member(s) undecided; "+
			"refusing to seal while member state remains unverified", e.dead, record.Log.Ensemble.Keys(), e.undecided),
		why:    e.why,
		silent: e.silent, others: e.undecided - len(e.silent), grace: e.grace,
	}
}

type verdict uint8

const (
	conclusive verdict = iota
	undecided
	witness
)

func (r *Recoverer) askMembers(ctx context.Context, held *claim, record Record, now uint64, watched []silentMember) (evidence, error) {
	graceMs := max(r.Members.LeaseTTLMs()*3, 20_000)
	held.why = map[string]string{}
	found := evidence{dead: held.dead, why: held.why, grace: time.Duration(graceMs) * time.Millisecond, rows: rows{}}
	for _, member := range record.Log.Ensemble.Keys() {
		if held.works {
			if err := held.beat(ctx); err != nil {
				return evidence{}, err
			}
		}
		var seen silentMember
		if at := slices.IndexFunc(watched, func(m silentMember) bool { return m.name == member }); at >= 0 {
			seen = watched[at]
		}
		said, silent, entries, err := r.askMember(ctx, held, member, record.placeOf(member), record.Log.Epoch, found.grace, now, seen)
		if err != nil {
			return evidence{}, err
		}
		switch said {
		case witness:
			found.witnesses++
		case undecided:
			found.undecided++
			if silent != nil {
				found.silent = append(found.silent, *silent)
			}
		case conclusive:
			if silent != nil {
				found.gone = append(found.gone, *silent)
			}
		}
		for _, entry := range entries {
			found.rows[rowKey{entry.Cell, entry.CellEpoch, entry.Txid}] = entry.Bytes
		}
	}
	return found, nil
}

var errNoSeal = errors.New("the member is there and did not answer the seal")

func (r *Recoverer) askMember(ctx context.Context, held *claim, member string, want place.ID, epoch uint64, grace time.Duration, now uint64, seen silentMember) (said verdict, silent *silentMember, entries []wire.Entry, err error) {
	read := r.Clock.Now()
	lease, known, err := outcome.Get(r.Members.ReadNodeLease(ctx, member))
	if ctx.Err() != nil {
		return undecided, nil, nil, ctx.Err()
	}
	switch {
	case err != nil:
		judged(ctx, held, member, epoch, undecided, 0, "its lease cannot be read: "+err.Error())
		if r.due("lease " + member) {
			r.Log.Warn("a recovery cannot read a log member's lease, so the member stays undecided", "member", member, "dead", held.dead, logline.Error(err))
		}
		return undecided, nil, nil, nil
	case !known && want.IsZero():
		judged(ctx, held, member, epoch, undecided, 0, "its lease is absent, so it cannot be asked (ledger 35.39)")
		return undecided, nil, nil, nil
	}

	lease.ExpiresMs = r.expires(lease)
	where := locate(lease, known, want)
	asked := silentMember{name: member, place: want, addr: where.addr, leaseOldMs: where.oldMs(grace)}
	if seen.addr == asked.addr {
		asked.silence = seen.silence
	}
	there := false
	if !asked.gone(grace, now) && !(held.glance && r.isQuiet(member, where.addr)) {
		if there = r.askAt(ctx, held.dead, &asked, read); ctx.Err() != nil {
			return undecided, nil, nil, ctx.Err()
		}
		held.works = held.works || there
	}
	if !there {
		return r.judgeSilence(ctx, held, &asked, where.expiresMs, epoch, grace, now)
	}

	type sealAnswer struct {
		wire.SealResp
		answered bool
		err      error
	}
	to := asked.target()
	sealed, err := during(ctx, held, func(ctx context.Context) (sealAnswer, error) {
		response, answered, err := r.Followers.Seal(ctx, to, wire.SealReq{Leader: held.dead, Epoch: epoch})
		return sealAnswer{response, answered, err}, nil
	})
	if err = cmp.Or(err, ctx.Err()); err != nil {
		return undecided, nil, nil, err
	}
	if errors.Is(sealed.err, errNotThePlace) {
		judged(ctx, held, member, epoch, undecided, 0, sealed.err.Error())
		return undecided, nil, nil, nil
	}
	if sealed.err != nil {
		if !sealed.answered {
			sealed.err = fmt.Errorf("%w: %w", errNoSeal, sealed.err)
		}
		judged(ctx, held, member, epoch, undecided, 0, "there, and no seal: "+sealed.err.Error())
		r.warnStuck(member, held.dead, sealed.err)
		return undecided, nil, nil, nil
	}
	holds := sealed.HeldFragmentEpoch

	type tailAnswer struct {
		wire.TailResp
		err error
	}
	reply, err := during(ctx, held, func(ctx context.Context) (tailAnswer, error) {
		reply, err := r.readTail(ctx, to, held.dead)
		return tailAnswer{reply, err}, nil
	})
	if err = cmp.Or(err, ctx.Err()); err != nil {
		return undecided, nil, nil, err
	}
	log := r.Log.With("member", member, "dead", held.dead, "epoch", epoch)
	if errors.Is(reply.err, errNotThePlace) {
		judged(ctx, held, member, epoch, undecided, 0, reply.err.Error())
		return undecided, nil, nil, nil
	}
	if reply.err != nil {
		if r.due("tail " + member + " " + held.dead) {
			log.Warn("recovery could not read a sealed member's tail: "+remedy(held.dead, reply.err),
				"answer", reason(reply.err), logline.Error(reply.err))
		}
		if holds == epoch {
			judged(ctx, held, member, epoch, undecided, 0, "sealed, tail unreadable: "+reply.err.Error())
			return undecided, nil, nil, nil
		}
		judged(ctx, held, member, epoch, conclusive, 0, "holds another epoch, tail unreadable")
		return conclusive, nil, nil, nil
	}
	slices.SortStableFunc(reply.Entries, func(a, b wire.Entry) int { return cmp.Compare(a.Seq, b.Seq) })
	if holds != epoch {
		judged(ctx, held, member, epoch, conclusive, len(reply.Entries), "holds another epoch")
		return conclusive, nil, reply.Entries, nil
	}
	said = judgeTail(sealed.SealResp, holds, reply.Range, reply.Entries)
	judged(ctx, held, member, epoch, said, len(reply.Entries), "seal and tail judged")
	if trace.NodeLog.On() {
		decided(ctx, "nodelog.takeover.member.answers", "seal and tail", trace.Peer(member), slog.Any("seal", sealed.SealResp), slog.Any("tail", reply.Range))
	}
	if said != witness {
		log.Warn("sealed follower did not prove its retained range",
			"base", sealed.Base, "end", sealed.End, "tail_range", reply.Range)
	}
	return said, nil, reply.Entries, nil
}

func (r *Recoverer) judgeSilence(ctx context.Context, held *claim, member *silentMember, expiresMs, epoch uint64, grace time.Duration, now uint64) (verdict, *silentMember, []wire.Entry, error) {
	if member.notAsked != nil {
		judged(ctx, held, member.name, epoch, undecided, 0, member.notAsked.Error())
		return undecided, nil, nil, nil
	}
	if member.gone(grace, now) || !silenceNeedsOwnGrace && member.leaseOldMs != 0 && member.leaseOldMs < now {
		judged(ctx, held, member.name, epoch, conclusive, 0, fmt.Sprintf("silent for %s, %d questions", member.silence.watched, member.silence.asks))
		return conclusive, member, nil, nil
	}
	if expiresMs > now {
		judged(ctx, held, member.name, epoch, undecided, 0, "it does not answer this node, and its lease is live: it runs, and cannot be reached from here")
		return undecided, nil, nil, nil
	}
	judged(ctx, held, member.name, epoch, undecided, 0, fmt.Sprintf("no answer for %s in %d questions; it counts as gone after %s of them",
		member.silence.watched.Round(time.Second), member.silence.asks, grace))
	return undecided, member, nil, nil
}

func judgeTail(sealed wire.SealResp, holds uint64, tail wire.TailRange, entries []wire.Entry) verdict {
	base := sealed.Base
	if tail.FragmentEpoch != holds || tail.Base != base || tail.End != sealed.End {
		return undecided
	}
	if !tail.Complete || !wire.TailCoversSealedRange(base, sealed.End, entries) {
		return conclusive
	}
	if sealed.FragmentEpoch != holds {
		return undecided
	}
	return witness
}

func saturatingAdd(a, b uint64) uint64 {
	if a+b < a {
		return math.MaxUint64
	}
	return a + b
}

func (r *Recoverer) declareEpochLoss(ctx context.Context, dead string, log logtier.LogRecord, places map[string]place.ID, now uint64) error {
	note := "no complete true witness survived; acked writes within the final flush window may be unrecovered"
	if len(places) > 0 {
		note += "; the disks of the members' places, if they still exist, may hold them: a node started on such a disk " +
			"under its name serves its fragments"
	}
	body, err := json.Marshal(struct {
		Leader       string              `json:"leader"`
		Epoch        uint64              `json:"epoch"`
		DeclaredAtMs uint64              `json:"declared_at_ms"`
		DeclaredBy   string              `json:"declared_by"`
		Ensemble     []string            `json:"ensemble"`
		Places       map[string]place.ID `json:"places,omitempty"`
		Note         string              `json:"note"`
	}{dead, log.Epoch, now, r.self.String(), log.Ensemble.Keys(), places, note})
	if err != nil {
		return err
	}
	if err := r.Bucket.Put(ctx, lossKey(dead, log.Epoch), body); err != nil {
		return err
	}
	r.Log.Warn("declared bounded loss: no complete true witness for an active log; recovery record written",
		"dead", dead, "epoch", log.Epoch)
	for _, member := range slices.Sorted(maps.Keys(places)) {
		r.Log.Error("a recovery gave up the writes only this log member held; the disk of its place, if it still exists, may "+
			"hold them: start a node on it under the member's name, and it serves them (a later recovery of a log that is "+
			"not sealed yet takes them)", "event", "nodelog_place_given_up", "dead", dead, "epoch", log.Epoch,
			"member", member, "place", places[member].String())
	}
	return nil
}

func lossKey(dead string, epoch uint64) string {
	return fmt.Sprintf("log/%s.e%d.loss.json", dead, epoch)
}

func (r *Recoverer) supersedeLoss(ctx context.Context, dead string, epoch uint64) {
	if err := r.markSuperseded(ctx, lossKey(dead, epoch)); err != nil {
		r.Log.Warn("could not mark an earlier loss record superseded", "record", lossKey(dead, epoch), logline.Error(err))
	}
}

func (r *Recoverer) disownLoss(ctx context.Context, dead string, epoch, declaredMs uint64) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), disownLimit)
	defer cancel()
	key := lossKey(dead, epoch)
	body, found, err := outcome.Get(r.Bucket.Get(ctx, key))
	var record map[string]any
	if err == nil && found {
		err = json.Unmarshal(body, &record)
	}
	declared, _ := record["declared_by"].(string)
	by, session := place.ParseSession(declared)
	mine := session && by == r.self && record["declared_at_ms"] == float64(declaredMs)
	if err == nil && mine {
		record["superseded_by"] = "the node that took this recovery over"
		record["superseded_at_ms"] = r.Clock.WallMs()
		record["note"] = "superseded: this node lost the recovery while it wrote this record. Whether anything was lost is what the other " +
			"node's recovery found: look for its log lines and its own loss records"
		if body, err = json.Marshal(record); err == nil {
			err = r.Bucket.Put(ctx, key, body)
		}
	}
	decided(ctx, "nodelog.takeover.loss.disowned", "the claim was lost while the record was written", slog.String("key", key),
		slog.Bool("mine", mine), trace.Err(err))
	if err != nil {
		r.Log.Warn("could not mark a loss record that this node no longer stands behind", "record", key, logline.Error(err))
	}
}

const disownLimit = 30 * time.Second

const silenceNeedsOwnGrace = decisions.SilenceNeedsOwnGrace

const warnEvery = time.Minute

func (r *Recoverer) due(about string) bool {
	now := r.Clock.Now()
	r.mu.Lock()
	defer r.mu.Unlock()
	if last, ok := r.warned[about]; ok && now-last < warnEvery {
		return false
	}
	if r.warned == nil || len(r.warned) > 1024 {
		r.warned = map[string]time.Duration{}
	}
	r.warned[about] = now
	return true
}

func (r *Recoverer) unreadable(key, waits string, err error) {
	if r.due("unreadable " + key) {
		r.Log.Warn("the node-log collector passed over an object it could not read; "+waits,
			"event", "nodelog_gc_unreadable", "key", key, logline.Error(err))
	}
}

func (r *Recoverer) warnStuck(member, dead string, err error) {
	if r.due("stuck " + member + " " + dead) {
		r.Log.Warn("a log member keeps a recovery waiting: "+remedy(dead, err),
			"member", member, "dead", dead, "answer", reason(err), logline.Error(err))
	}
}

func reason(err error) string {
	if status := (*transport.StatusError)(nil); errors.As(err, &status) {
		return status.Answer
	}
	return ""
}

func remedy(dead string, err error) string {
	const (
		version = "it speaks another protocol version. Upgrade the older of the two nodes"
		foreign = "what answers at its address is not a node of this fleet (another program, or a proxy in between). " +
			"Start the member again, and its lease names its address; " + goneForGood
	)
	var status *transport.StatusError
	var other *transport.VersionError
	var answered *transport.AnsweredError
	switch {
	case errors.Is(err, errLate):
		return "it took the request and is slow to answer. Look at that node's disk and load; it is asked again"
	case errors.As(err, &status) && status.Foreign, errors.As(err, &other) && other.Foreign:
		return foreign
	case errors.Is(err, transport.ErrUnsigned):
		return "what answers at its address does not sign as this member (another program or node, a proxy that drops headers, " +
			"or the member with an older version: upgrade it). Start the member again, and its lease names its address; " + goneForGood
	case errors.As(err, &other):
		return version
	case errors.Is(err, errNoSeal):
		return "it is there and does not answer the seal (its handler failed, or it was killed, perhaps for the memory its " +
			"fragment takes); its own log says why. Its files may be whole: leave them in place. Stopped for good, it counts " +
			"as gone one grace later, and the acknowledged writes only it held are given up"
	case errors.As(err, &answered):
		return "its answer broke off (a restart, or the network between); it is asked again"
	case status == nil:
		return "its answer does not decode. Compare the two nodes' versions"
	}
	switch status.Status {
	case http.StatusUpgradeRequired:
		return version
	case http.StatusUnauthorized:
		return "it does not accept this node's signature. Compare the two nodes' clocks and their peer secret"
	case http.StatusConflict:
		if !wrongTarget(status) {
			return "it took the request for one it has seen; it is asked again"
		}
		return "another node has its address now. Start the member again, and its lease names the new one; " + goneForGood
	case http.StatusServiceUnavailable:
		return "it is stopping or overloaded; it is asked again"
	}
	if strings.HasPrefix(status.Answer, wire.UndecodableState) {
		return fmt.Sprintf("its state file for that session does not decode. Repair peerlog/%s/state.json on that node. "+
			"Moving that directory out of peerlog/ instead lets the recovery go on, and gives up the acknowledged writes "+
			"held only there", dead)
	}
	return "its log store refuses, and its files may be whole: leave them in place, and repair what the answer names " +
		"(its disk, a file's permissions)"
}

func wrongTarget(status *transport.StatusError) bool {
	return status.Status == http.StatusConflict && strings.Contains(status.Answer, "targets a different node session")
}

const goneForGood = "without it the recovery goes on only when nothing answers at the old address, and gives up the " +
	"acknowledged writes only the member held"
