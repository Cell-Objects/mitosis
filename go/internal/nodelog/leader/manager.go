package leader

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/Cell-Objects/mitosis-go/go/internal/logtier"
	"github.com/Cell-Objects/mitosis-go/go/internal/nodelog/leader/record"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/parts"
	"github.com/Cell-Objects/mitosis-go/go/internal/replica/bundle"
	"github.com/Cell-Objects/mitosis-go/go/internal/trace"
)

type Config struct {
	Session   string
	Bucket    Bucket              `required:"takes the bundles of saves"`
	Records   Records             `required:"the log's record in the lease"`
	Lease     record.Lease        `required:"writes the log's record"`
	Peers     Peers               `required:"the nodes that may be asked to keep copies"`
	Followers FollowerEligibility `required:"says which nodes may keep copies: one without a lasting disk loses them at its restart (DP-1)"`
	Coverage  Coverage            `required:"says which saves are in the bucket, so that a copy may go"`
	Transport Transport           `required:"carries the saves to the followers"`
	Health    Health              `required:"remembers how each follower does"`
	Policy    logtier.EvictionPolicy
	Settings  Settings
	Clock     Clock `required:"times the rounds"`
	Log       *slog.Logger
}

type Manager struct {
	Config
	node     string
	live     *record.Live
	children *tasks
	index    *BundleIndex
	cache    bundleCache

	suspectSelf atomic.Bool
	skipped     skippedPeers
	lonelyPass  atomic.Bool

	mu          sync.Mutex
	installed   *shipper
	closing     bool
	flushes     int
	bundleSeq   uint64
	shortfallMs *uint64
}

func NewManager(config Config) *Manager {
	parts.Must(config)
	if config.Log == nil {
		config.Log = slog.Default()
	}
	node, _, _ := strings.Cut(config.Session, "/")
	return &Manager{
		Config:   config,
		node:     node,
		live:     record.NewLive(config.Lease, config.Clock.NewTimer),
		children: newTasks(),
		index:    newBundleIndex(),
	}
}

func (m *Manager) Bundles() *BundleIndex { return m.index }

func (m *Manager) current() *shipper {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.installed
}

func (m *Manager) ShipAtEpoch(epoch uint64, batch []Entry, coveredSeq uint64) *Round {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.installed == nil || m.installed.record.Epoch != epoch {
		if trace.NodeLog.On() {
			installed := uint64(0)
			if m.installed != nil {
				installed = m.installed.record.Epoch
			}
			m.decided(context.Background(), "nodelog.leader.ship.refused", "no ensemble at the capture's epoch",
				trace.Epoch(epoch), slog.Uint64("installed_epoch", installed), slog.Int("entries", len(batch)))
		}
		return newRound(m.children.ctx, nil).resolve(0, false)
	}
	if trace.NodeLog.On() {
		rows, bytes := make([]string, 0, min(len(batch), 32)), 0
		for _, entry := range batch {
			if len(rows) < cap(rows) {
				rows = append(rows, fmt.Sprintf("%s e%d t%d", entry.Cell, entry.Epoch, entry.TXID))
			}
			bytes += len(entry.Bytes)
		}
		trace.NodeLog.Event(context.Background(), "nodelog.leader.ship", slog.String("session", m.Session), trace.Epoch(epoch),
			slog.Int("entries", len(batch)), slog.Int("bytes", bytes), slog.Uint64("covered_seq", coveredSeq), trace.In(rows))
	}
	return m.installed.ship(m.children, batch, coveredSeq, func() { m.suspectSelf.Store(false) })
}

func (m *Manager) Pipeline() int {
	if s := m.current(); s != nil {
		return s.pipeline
	}
	return 1
}

func (m *Manager) Admit() bool {
	s := m.current()
	return s == nil || s.lanes.Admit()
}

func (m *Manager) Active() bool {
	s := m.current()
	return s != nil && s.active()
}

func (m *Manager) Epoch() uint64 {
	if s := m.current(); s != nil {
		return s.record.Epoch
	}
	return 0
}

func (m *Manager) Healthy() bool { return m.Active() }

func (m *Manager) width() int {
	if s := m.current(); s != nil {
		return len(s.members)
	}
	return 0
}

func (m *Manager) abandon() {
	m.children.stop()
	m.mu.Lock()
	defer m.mu.Unlock()
	m.closing = true
	if m.installed != nil {
		m.installed.degrade("local durability shutdown")
		m.installed.endLanes()
		m.installed = nil
	}
}

func bundleRows(entries []bundle.Entry) (body []byte, rows []bundle.Row, err error) {
	if body, err = bundle.Encode(entries); err != nil {
		return nil, nil, err
	}
	rows, err = bundle.DecodeRows(body)
	return body, rows, err
}

type skippedPeers struct{ draining, mayNotFollow uint }
