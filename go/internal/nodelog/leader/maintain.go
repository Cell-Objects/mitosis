package leader

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"github.com/Cell-Objects/mitosis-go/go/internal/core/ordered"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/place"
	"github.com/Cell-Objects/mitosis-go/go/internal/logtier"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
	"github.com/Cell-Objects/mitosis-go/go/internal/testhooks"
	"github.com/Cell-Objects/mitosis-go/go/internal/trace"
)

const (
	recruitFollowers    = 2
	shortfallIntervalMs = 300_000
)

func (m *Manager) Maintain(ctx context.Context) (err error) {
	why := "installed a new ensemble"
	m.lonelyPass.Store(false)
	if trace.NodeLog.On() {
		began := m.Clock.Now()
		defer func() {
			trace.NodeLog.Event(ctx, "nodelog.leader.maintain", slog.String("session", m.Session), slog.String("reason", why),
				trace.Epoch(m.Epoch()), slog.Bool("healthy", m.Healthy()), trace.Err(err), trace.Dur(m.Clock.Now()-began))
		}()
	}
	if m.children.isStopped() {
		why = "stopped"
		return nil
	}
	if m.Healthy() && m.width() >= recruitFollowers {
		why = "healthy and full"
		return nil
	}
	if m.suspectSelf.Load() {
		why = "this node suspects itself (correlated stall)"
		return nil
	}
	members, livePeers, err := m.recruits(ctx)
	if err != nil {
		why = "recruit read failed"
		return err
	}

	transition, err := m.live.Begin(ctx)
	if err != nil {
		why = "record transition unavailable"
		return err
	}
	defer transition.End()
	if !transition.Running() {
		why = "the session is quiescing"
		return nil
	}
	if old := m.current(); old != nil {
		if old.active() && len(members) <= len(old.members) {
			why = "active ensemble, no wider one available"
			return nil
		}
		old.degraded.Store(true)
		inFlight := old.inFlight()
		if !logtier.MayReconfigure(inFlight, m.Coverage.AllFragmentRowsTiered()) {
			why = "degraded; drain barrier not met"
			return nil
		}
	}
	if len(members) == 0 {
		m.reportShortfall(livePeers)
		why = "no eligible peer"
		m.lonelyPass.Store(m.current() == nil || len(m.current().members) == 0)
		return nil
	}
	if !m.Coverage.AllFragmentRowsTiered() {
		why = "fragment rows not all tiered"
		return nil
	}

	var next logtier.LogRecord
	var ensemble ordered.OrderedSet[string]
	for _, member := range members {
		ensemble.Insert(member.Node)
	}
	publication, found, err := outcome.Get(transition.Current())
	current := publication.Log
	if err != nil {
		why = "record read failed"
		return err
	}
	var prior *logtier.LogRecord
	if found {
		prior = &current
	}
	switch step := logtier.LogTierMaintainStep(prior); step.Kind {
	case logtier.MaintainStepWait:
		why = "the record says wait"
		return nil
	case logtier.MaintainStepCreateFresh:
		created, ok := logtier.CreateRecord(ensemble, 0)
		if !ok {
			return errors.New("empty ensemble")
		}
		next = created
	case logtier.MaintainStepReopen:
		next = logtier.LogRecord{Epoch: step.Epoch, Ensemble: ensemble, State: logtier.LogStateOpen}
	}
	if m.children.isStopped() {
		why = "stopped before the publish"
		return nil
	}
	places := map[string]place.Seen{}
	for _, member := range members {
		places[member.Node] = place.Seen{ID: member.Place, Start: member.Start}
	}
	if err := transition.PublishEnsemble(ctx, next, places); err != nil {
		why = "publish failed"
		return fmt.Errorf("open log epoch %d: %w", next.Epoch, err)
	}
	if trace.NodeLog.On() {
		names := make([]string, len(members))
		for at, member := range members {
			names[at] = member.Node
		}
		why = fmt.Sprintf("installed epoch %d with %v", next.Epoch, names)
	}
	testhooks.Pause("maintain.published", "", func() string {
		return fmt.Sprintf("session=%s log_epoch=%d members=%v", m.Session, next.Epoch, next.Ensemble.Keys())
	})
	testhooks.Ensemble(next.Epoch, next.Ensemble.Keys, m.Coverage.AllFragmentRowsTiered)
	m.install(next, members)
	return nil
}

func (m *Manager) recruits(ctx context.Context) (members []Member, livePeers uint, err error) {
	peers, err := m.Peers.ReadCapacityPeers(ctx)
	if err != nil {
		return nil, 0, err
	}
	var draining, mayNotFollow uint
	defer func() {
		m.mu.Lock()
		m.skipped = skippedPeers{draining: draining, mayNotFollow: mayNotFollow}
		m.mu.Unlock()
	}()
	wall, mono := m.Clock.WallMs(), monoMs(m.Clock)
	m.Health.With(func(health *logtier.FollowerHealth) {
		for _, peer := range peers {
			if peer.Node == m.node || peer.ExpiresMs <= wall {
				continue
			}
			livePeers++
			if peer.Draining {
				draining++
				continue
			}
			if !m.Followers.MayFollow(peer.Node) {
				mayNotFollow++
				continue
			}
			if len(members) < recruitFollowers && !health.Quarantined(peer.Node, mono) {
				seen := m.Followers.PlaceOf(peer.Node)
				members = append(members, Member{Node: peer.Node, Addr: peer.Addr, Place: seen.ID, Start: seen.Start})
			}
		}
	})
	return members, livePeers, nil
}

func (m *Manager) install(next logtier.LogRecord, members []Member) {
	m.Health.With((*logtier.FollowerHealth).Reset)

	m.mu.Lock()
	defer m.mu.Unlock()
	lanes := m.Transport.Open(members, m.Settings, m.Clock)
	ctx, cancel := context.WithCancel(m.children.ctx)
	if !m.children.run(func() {
		defer cancel()
		lanes.Run(ctx, m.children.stopping)
	}) {
		cancel()
		lanes.Close()
		return
	}
	if m.installed != nil {
		m.installed.lanes.Close()
		m.installed.endLanes()
	}
	m.installed = &shipper{
		session:  m.Session,
		live:     m.live,
		record:   next,
		members:  members,
		lanes:    lanes,
		pipeline: m.Settings.Pipeline,
		endLanes: cancel,
		log:      m.Log,
	}
	m.Log.Info("log ensemble open; fleet acks enabled", "epoch", next.Epoch, "members", next.Ensemble.Keys())
}

func (m *Manager) reportShortfall(livePeers uint) {
	now := monoMs(m.Clock)
	m.mu.Lock()
	shortfall, due := logtier.FleetShortfall(livePeers, now, m.shortfallMs, shortfallIntervalMs)
	if due {
		m.shortfallMs = &now
	}
	skipped := m.skipped
	m.mu.Unlock()
	switch {
	case !due:
	case shortfall == logtier.ShortfallNoPeer:
		m.Log.Info("fleet durability requested and no peer is available; writes wait for the bucket. "+
			"A second node acknowledges a write when its follower holds it on disk, which is much faster",
			"live_peers", livePeers)
	default:
		m.Log.Warn("fleet durability requested and no peer is eligible; writes wait for the bucket. "+
			"Every live peer is quarantined for incapability or has not been recruited yet",
			"live_peers", livePeers, "may_not_follow", skipped.mayNotFollow, "draining", skipped.draining,
			"hint", "a peer may follow only with a persistent CELLOBJECTS_WATCH (its lease says follower)")
	}
}
