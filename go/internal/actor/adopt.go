package actor

import (
	"cmp"
	"context"
	"hash/fnv"
	"log/slog"
	"slices"
	"strings"

	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/arith"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/rebalance"
	"github.com/Cell-Objects/mitosis-go/go/internal/trace"
)

const (
	handoffDirectoryMaxAgeMs uint64 = 500
	handoffRetryMs           uint64 = 250
	handoffHops                     = 4
	drainPatienceMs          uint64 = 2_000
)

type handoffDirectory struct {
	mu            Mutex
	sampledMonoMs option.Opt[uint64]
	peers         []core.CapacityPeer
}

func (a *Actor) startAdoption(e core.EffectAdoptReleased) {
	adoption := adoption{
		actor: a.opts, directory: a.directory, rebalance: e.Rebalance,
		request: HandoffRequest{Cell: e.Cell, ReleasedEpoch: e.ReleasedEpoch},
	}
	limit := option.None[uint64]()
	if e.Rebalance {
		limit = option.Some(a.opts.OperationDeadlineMs)
	}
	env := a.opts.Env
	a.start("adopt_released", e.Op, e.Cell, func(ctx context.Context) Completed {
		started := env.MonoMs()
		result, finished := within(ctx, env, limit, adoption.run)
		if ctx.Err() != nil {
			return Completed{}
		}
		failed := Completed{Event: core.EventSuccessorAdopted{Op: e.Op, Result: option.Err[core.AdoptedCell](core.FailureDefinite)}}
		if !finished {
			adoption.actor.Log.Warn("no peer acquired a balanced cell before the deadline",
				"event", "rebalance_adoption_timed_out", "cell", e.Cell, "released_epoch", e.ReleasedEpoch)
			return failed
		}
		if !result.found {
			adoption.actor.Log.Info("no peer took a released cell; the next request claims it from the bucket",
				"event", "drain_adoption_abandoned", "cell", e.Cell, "released_epoch", e.ReleasedEpoch,
				"candidates", result.candidates, "waited_ms", arith.SatSubU64(env.MonoMs(), started))
			return failed
		}
		return Completed{Event: core.EventSuccessorAdopted{Op: e.Op, Result: option.Ok[core.Failure](result.owner)}}
	})
}

type adoption struct {
	actor     Options
	directory *handoffDirectory
	request   HandoffRequest
	rebalance bool
}

type adopted struct {
	owner      core.AdoptedCell
	found      bool
	candidates int
}

func (d *adoption) run(ctx context.Context) adopted {
	env := d.actor.Env
	started := env.MonoMs()
	for ctx.Err() == nil {
		peers, listed := d.candidates(ctx)
		for _, peer := range peers {
			target := core.AdoptedCell{Node: peer.Node, Addr: peer.Addr, PeerProtocol: peer.PeerProtocol}
			if owner, ok := d.ask(ctx, target); ok {
				return adopted{owner: owner, found: true, candidates: len(peers)}
			}
		}
		if !d.rebalance && listed && (len(peers) == 0 || arith.SatSubU64(env.MonoMs(), started) >= drainPatienceMs) {
			if trace.Actor.On() {
				decide(ctx, "adopt.give_up", trace.Cell(d.request.Cell), slog.Int("candidates", len(peers)),
					slog.Uint64("waited_ms", arith.SatSubU64(env.MonoMs(), started)), slog.Uint64("patience_ms", drainPatienceMs))
			}
			return adopted{candidates: len(peers)}
		}
		if env.Sleep(ctx, handoffRetryMs) != nil {
			break
		}
	}
	return adopted{}
}

func (d *adoption) ask(ctx context.Context, target core.AdoptedCell) (core.AdoptedCell, bool) {
	visited := map[string]bool{}
	for range handoffHops {
		if ctx.Err() != nil || target.Node == d.actor.Node || target.Addr == "" ||
			target.PeerProtocol != d.actor.Lease.PeerProtocol || visited[target.Node] {
			break
		}
		visited[target.Node] = true
		attempt, err := d.actor.Peers.Handoff(ctx, target, d.request)
		if trace.Actor.On() {
			decide(ctx, "adopt.ask", trace.Cell(d.request.Cell), trace.Peer(target.Node), slog.Uint64("released_epoch", d.request.ReleasedEpoch),
				trace.Out(attempt), trace.Err(err), trace.Outcome(outcome(err)))
		}
		if err != nil {
			d.actor.Log.Debug("successor handoff request failed", "event", "cell_handoff_failed",
				"cell", d.request.Cell, "successor", target.Node, logline.Error(err))
			break
		}
		switch attempt := attempt.(type) {
		case HandoffAccepted:
			if attempt.Owner.Epoch > d.request.ReleasedEpoch {
				d.actor.Log.Info("successor acquired a released cell for demand-driven restore", "event", "cell_handoff_accepted",
					"cell", d.request.Cell, "released_epoch", d.request.ReleasedEpoch,
					"successor", attempt.Owner.Node, "successor_epoch", attempt.Owner.Epoch)
				return attempt.Owner, true
			}
			return core.AdoptedCell{}, false
		case HandoffCurrentOwner:
			target = attempt.Owner
		case HandoffRefused:
			return core.AdoptedCell{}, false
		default:
			return core.AdoptedCell{}, false
		}
	}
	return core.AdoptedCell{}, false
}

func (d *adoption) candidates(ctx context.Context) (peers []core.CapacityPeer, listed bool) {
	env := d.actor.Env
	if d.directory.mu.Lock(ctx) != nil {
		return nil, false
	}
	defer d.directory.mu.Unlock()
	now := env.MonoMs()
	sampled, known := d.directory.sampledMonoMs.Get()
	if !known || arith.SatSubU64(now, sampled) >= handoffDirectoryMaxAgeMs {
		peers, err := d.actor.Ownership.CapacityPeers(ctx)
		if err != nil {
			d.actor.Log.Warn("capacity peer read failed", logline.Error(err))
			return nil, false
		}
		d.directory.peers, d.directory.sampledMonoMs = peers, option.Some(now)
	}
	ranked := rankHandoffCandidates(d.directory.peers, d.actor.Node, d.request.Cell, env.WallMs(), d.actor.Lease.PeerProtocol)
	if trace.Actor.On() {
		excluded := map[string]string{}
		for _, peer := range d.directory.peers {
			if why := handoffExclusion(peer, d.actor.Node, env.WallMs(), d.actor.Lease.PeerProtocol); why != "" {
				excluded[peer.Node] = why
			}
		}
		names := make([]string, len(ranked))
		for i, peer := range ranked {
			names[i] = peer.Node
		}
		decide(ctx, "adopt.candidates", trace.Cell(d.request.Cell), slog.Bool("rebalance", d.rebalance),
			slog.Int("peers", len(d.directory.peers)), slog.Any("ranked", names), slog.Any("excluded", excluded))
	}
	if len(ranked) == 0 {
		d.actor.Log.Debug("no peer can adopt a released cell", "event", "handoff_no_candidate", "cell", d.request.Cell)
	}
	if !d.rebalance {
		return ranked, true
	}
	receivers := rebalance.Receivers(d.directory.peers, d.actor.Node, env.WallMs(), d.actor.LeaseTTLMs)
	ranked = slices.DeleteFunc(ranked, func(peer core.CapacityPeer) bool { return !slices.Contains(receivers, peer.Node) })
	slices.SortStableFunc(ranked, func(x, y core.CapacityPeer) int {
		return cmp.Compare(slices.Index(receivers, x.Node), slices.Index(receivers, y.Node))
	})
	return ranked, true
}

func handoffExclusion(peer core.CapacityPeer, source string, wallMs uint64, protocol uint16) string {
	switch {
	case peer.Node == source:
		return "source"
	case peer.ExpiresMs <= wallMs:
		return "expiry"
	case peer.Addr == "":
		return "addr"
	case peer.PeerProtocol != protocol:
		return "protocol"
	case peer.SampledMs == 0:
		return "sampled_ms"
	case !peer.ReportsAdoptionCapacity():
		return "reports_adoption_capacity"
	case !peer.PacedHandoff:
		return "paced_handoff"
	}
	return ""
}

func rankHandoffCandidates(peers []core.CapacityPeer, source, cell string, wallMs uint64, protocol uint16) []core.CapacityPeer {
	var ranked []core.CapacityPeer
	for _, peer := range peers {
		if handoffExclusion(peer, source, wallMs, protocol) == "" {
			ranked = append(ranked, peer)
		}
	}
	slices.SortStableFunc(ranked, func(x, y core.CapacityPeer) int {
		return cmp.Or(
			cmp.Compare(x.ResidentCells, y.ResidentCells),
			cmp.Compare(x.HostWebsockets, y.HostWebsockets),
			cmp.Compare(x.InUseBytes.UnwrapOr(x.RssBytes), y.InUseBytes.UnwrapOr(y.RssBytes)),
			cmp.Compare(handoffTieBreak(cell, x.Node), handoffTieBreak(cell, y.Node)),
			strings.Compare(x.Node, y.Node),
		)
	})
	return ranked
}

func handoffTieBreak(cell, node string) uint64 {
	h := fnv.New64a()
	h.Write([]byte(cell))
	h.Write([]byte{0xff})
	h.Write([]byte(node))
	return h.Sum64()
}
