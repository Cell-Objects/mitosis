package leader

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
	"github.com/Cell-Objects/mitosis-go/go/internal/logtier"
	"github.com/Cell-Objects/mitosis-go/go/internal/nodelog/wire"
	"github.com/Cell-Objects/mitosis-go/go/internal/trace"
)

const probeQuietMs = 2_000

func (m *Manager) EvictGrayFollowers() bool {
	s := m.current()
	if s == nil || !s.active() {
		return false
	}
	now := monoMs(m.Clock)
	nodes := make([]string, len(s.members))
	for at, member := range s.members {
		nodes[at] = member.Node
	}
	var stalled bool
	var evicted string
	var detail logtier.VerdictDetail
	m.Health.With(func(health *logtier.FollowerHealth) {
		if stalled = health.CorrelatedStall(&m.Policy, nodes, now); stalled || !health.SwapAllowed(&m.Policy, now) {
			return
		}
		for _, node := range nodes {
			var verdict logtier.Verdict
			if verdict, detail = health.VerdictDetailed(&m.Policy, node, nodes, now); verdict == logtier.VerdictEvict {
				evicted = node
				health.Evicted(&m.Policy, node, now)
				return
			}
		}
	})
	if stalled {
		m.suspectSelf.Store(true)
		m.decided(context.Background(), "nodelog.leader.evict", "correlated member stall; suspecting ourselves", slog.Any("members", nodes))
		s.degrade("correlated member stall; suspecting ourselves")
		return true
	}
	if evicted == "" {
		return false
	}
	m.Log.Warn("gray follower evicted",
		"event", "log_evict_verdict",
		"member", evicted,
		"rule", detail.Rule,
		"outstanding_ms", detail.OutstandingMs,
		"own_median_ms", detail.OwnMedianMs,
		"samples", detail.Samples,
		"sibling_median_ms", detail.SiblingMedianMs,
		"threshold_ms", detail.ThresholdMs,
		"suspect_ms", detail.SuspectMs,
		"backstop_ms", m.Policy.BackstopMs,
		"budget_ms", m.Policy.BudgetMs)
	m.decided(context.Background(), "nodelog.leader.evict", "gray follower evicted", trace.Peer(evicted), slog.Any("detail", detail),
		slog.Any("members", nodes))
	s.degrade(fmt.Sprintf("gray follower %s evicted", evicted))
	return true
}

func (m *Manager) ProbeFollowers() {
	s := m.current()
	if s == nil {
		return
	}
	for _, member := range s.members {
		var due bool
		now := monoMs(m.Clock)
		m.Health.With(func(health *logtier.FollowerHealth) {
			due = health.ProbeDue(member.Node, now, probeQuietMs)
		})
		if due {
			m.children.run(func() { m.probe(s, member) })
		}
	}
}

func (m *Manager) probe(s *shipper, member Member) {
	started := monoMs(m.Clock)
	m.Health.With(func(health *logtier.FollowerHealth) { health.AppendStarted(member.Node, started) })

	ctx, cancel := context.WithCancel(m.children.ctx)
	defer cancel()
	finished := make(chan struct{})
	var result ProbeResult
	var err error
	go func() {
		defer close(finished)
		result, err = m.Transport.Probe(ctx, member, &wire.AppendReq{Leader: s.session, Epoch: s.record.Epoch})
	}()
	select {
	case <-finished:
	case <-m.children.stopping:
		cancel()
		<-finished
	}
	if m.children.isStopped() {
		return
	}
	done := monoMs(m.Clock)
	m.Health.With(func(health *logtier.FollowerHealth) {
		health.AppendCompleted(member.Node, done, done-started)
		if result == ProbeIncapable {
			health.AppendIncapable(&m.Policy, member.Node, done)
		}
	})
	switch result {
	case ProbeAnswered:
		m.suspectSelf.Store(false)
	case ProbeIncapable:
		m.Log.Warn("follower cannot serve log appends; quarantined from recruitment",
			"member", member.Node, logline.Error(err))
	case ProbeFailed:
	}
}
