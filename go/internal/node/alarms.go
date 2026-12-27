package node

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net/http"
	"slices"
	"sync"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/actor"
	"github.com/Cell-Objects/mitosis-go/go/internal/alarm"
	"github.com/Cell-Objects/mitosis-go/go/internal/alarm/fleetclock"
	"github.com/Cell-Objects/mitosis-go/go/internal/cellhost"
	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/engine/wire"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/actorport"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/bucket"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/deadnode"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/leases/capacity"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/peerauth"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/place"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/records"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/stopwatch"
	policyoutcome "github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/protocol"
)

const defaultWakerTickMs = 60_000

type alarms struct {
	log     *slog.Logger
	clock   *fleetclock.Shared
	notes   *alarm.Notes
	role    *deadnode.Role
	dead    *deadnode.GC
	tickMs  uint64
	noCells bool

	stop     context.CancelFunc
	running  sync.WaitGroup
	givingUp sync.WaitGroup
}

type alarmPeriods struct {
	tidyMs, adoptMs, rereadMs, lookMaxMs uint64
}

func newAlarms(to *connections, c *cells, config cellsConfig, store *bucket.Store, generation string, tickMs uint64, periods alarmPeriods, noCells bool, leaseTTLMs uint64) *alarms {
	a := &alarms{log: config.Log, clock: config.Clock, tickMs: tickMs, noCells: noCells}
	a.notes = connect(to, &alarm.Notes{
		Bucket:  alarm.Store{Store: store},
		Host:    noteHost{c},
		Owners:  noteOwners{c},
		Fleet:   noteFleet{c},
		Peers:   notePeers{c},
		Open:    func(cell string) { _ = c.handle.Tell(actor.MsgWakeHint{Cell: cell, Scope: core.WakeHintScopeFleet}) },
		Confirm: func(cell string) { c.host.ConfirmCovered(cell) },
		Clock:   notesClock{config.Clock},
		Node:    config.Node, Folder: alarm.RunName(config.Node, generation),
		TidyMs: float64(periods.tidyMs), AdoptMs: float64(cmp.Or(periods.adoptMs, tickMs)), RereadMs: float64(periods.rereadMs),
		LookMs: float64(tickMs), LookMaxMs: float64(periods.lookMaxMs),
		Log: config.Log,
	})
	a.notes.Start()
	a.role = connect(to, &deadnode.Role{Bucket: store, Node: config.Node, WallMs: c.env.WallMs, NoCells: noCells, Logger: config.Log,
		Stamps: c.stamps, Watch: stopwatch.New(deadnode.RoleTTLMs(tickMs))})
	a.dead = deadnode.New(connect(to, deadnode.Options{Bucket: store, Role: a.role, Clock: c.env, Watch: c.fleet.watch, Logger: config.Log, LeaseTTLMs: leaseTTLMs,
		Stamps: c.stamps}))
	return a
}

func (a *alarms) start() {
	ctx, cancel := context.WithCancel(context.Background())
	a.stop = cancel
	a.running.Go(func() {
		if !a.noCells {
			a.notes.Run(ctx)
		}
	})
	a.running.Go(func() {
		for pause(ctx, time.Duration(max(a.tickMs, 1))*time.Millisecond) == nil {
			if _, _, err := a.dead.RunElectedPass(ctx, a.tickMs); err != nil {
				continue
			}
		}
	})
	if !a.noCells {
		a.running.Go(func() { a.afterTheFirstVote(ctx) })
	}
}

type notesClock struct{ *fleetclock.Shared }

func (c notesClock) LatestMs() int64 {
	if !c.HasTime() {
		return math.MinInt64
	}
	return c.Now().UnixMilli()
}

func (notesClock) Stopwatch() float64 { return alarm.StopwatchMs() }

func (a *alarms) afterTheFirstVote(ctx context.Context) {
	for !a.clock.HasTime() {
		if pause(ctx, time.Second) != nil {
			return
		}
	}
	for _, cell := range a.notes.Host.Opened() {
		a.notes.Confirm(cell)
	}
}

func pause(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(min(d, time.Minute))
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func (a *alarms) startGiveUp(limit time.Duration) {
	if a == nil || a.role == nil {
		return
	}
	a.notes.Drain()
	a.givingUp.Go(func() {
		ctx, cancel := context.WithTimeout(context.Background(), limit)
		defer cancel()
		a.role.GiveUp(ctx)
	})
}

func (a *alarms) close() {
	a.givingUp.Wait()
	if a.stop != nil {
		a.stop()
		a.running.Wait()
	}
	a.notes.Close()
}

func (a *alarms) fleetSampled(nowMs uint64, sample capacity.View) {
	a.notes.Alive(takers(nowMs, sample))
}

func takers(nowMs uint64, sample capacity.View) (names []string) {
	for _, peer := range sample.Peers {
		if peer.ExpiresMs > nowMs && !peer.Draining && !slices.Contains(sample.NoCells, peer.Node) {
			names = append(names, string(peer.Node))
		}
	}
	return names
}

func (a *alarms) wake(to *connections) actor.Wake {
	return connect(to, actorport.Wake{Notes: a.notes})
}

type noteHost struct{ c *cells }

func (h noteHost) Alarm(cell string) (int64, bool, uint64, uint64, bool) {
	return h.c.host.AlarmAt(cell)
}
func (h noteHost) Opened() []string { return h.c.host.OpenCells() }
func (h noteHost) Prove(ctx context.Context, cell string, epoch, position uint64) error {
	_, err := h.c.host.ProveAlarm(ctx, cell, epoch, position)
	return err
}

type noteOwners struct{ c *cells }

func (o noteOwners) Owner(ctx context.Context, cell string) (string, uint64, bool, error) {
	record, found, err := policyoutcome.Get(o.c.fleet.owners.Read(ctx, cell))
	if err != nil || !found {
		return "", 0, false, err
	}
	node, named := record.Node.Get()
	return string(node), uint64(record.Epoch), named, nil
}

type noteFleet struct{ c *cells }

func (f noteFleet) Gone(ctx context.Context, node, mark string) (bool, error) {
	record, found, err := policyoutcome.Get(f.c.fleet.lease.Read(ctx, node))
	switch {
	case err != nil:
		return false, err
	case !found:
		return true, nil
	case mark != "" && alarm.RunMark(record.Generation) != mark:
		return true, nil
	}
	return record.ExpiresMs <= f.c.env.WallMs(), nil
}

func readLease(ctx context.Context, store *bucket.Store, node string) (records.NodeLease, bool, error) {
	body, found, err := policyoutcome.Get(store.Lookup(ctx, records.NodeLeaseKey(node)))
	if err != nil || !found {
		return records.NodeLease{}, found, err
	}
	lease, err := records.DecodeNodeLease(body)
	if err != nil {
		return records.NodeLease{}, false, fmt.Errorf("the lease does not decode: %w", err)
	}
	return lease, true, nil
}

type notePeers struct{ c *cells }

var errNoAddress = errors.New("the node's lease names no address")

func (p notePeers) Note(ctx context.Context, node, cell string, atMs int64) error {
	lease, found, err := readLease(ctx, p.c.fleet.store, node)
	switch {
	case err != nil:
		return err
	case !found || lease.Addr == "":
		return errNoAddress
	}
	return noteSender{p.c.peers.ask}.send(ctx, node, lease, protocol.AlarmNoteRequest{Cell: cell, AtMs: atMs})
}

type noteSender struct{ peerauth.Asker }

const maxAlarmNoteAnswer = 64 << 10

func (s noteSender) send(ctx context.Context, node string, lease records.NodeLease, request protocol.AlarmNoteRequest) error {
	target := place.Names{Place: lease.Place}
	target.Run, _ = place.ParseRun(lease.Generation)
	err := s.once(ctx, node, lease.Addr, target, request)
	var other *peerauth.NotServed
	if !errors.As(err, &other) {
		return err
	}
	by, notMe := other.Says.(peerauth.NotMe)
	if !notMe || target.Place.IsZero() || by.Names.Place != target.Place || by.Names.Run == target.Run {
		return err
	}
	return s.once(ctx, node, lease.Addr, place.Names{Place: target.Place, Run: by.Names.Run}, request)
}

func (s noteSender) once(ctx context.Context, node, addr string, target place.Names, note protocol.AlarmNoteRequest) error {
	body, err := json.Marshal(note)
	if err != nil {
		return err
	}
	served, err := s.Ask(ctx, peerauth.Target{Node: node, Addr: addr, Names: target}, protocol.AlarmNotePath, body, maxAlarmNoteAnswer)
	if other := (*peerauth.NotServed)(nil); errors.As(err, &other) {
		return fmt.Errorf("%w of %s: %w", alarm.ErrRefused, note.Cell, err)
	}
	if err == nil && served.Status != http.StatusOK {
		return fmt.Errorf("%w of %s: %s answered %d %s", alarm.ErrRefused, note.Cell, node, served.Status, peerauth.Words(served))
	}
	return err
}

func (n *Node) TakeAlarmNote(ctx context.Context, cell string, atMs int64) error {
	if n.cells.alarms.noCells {
		n.cells.fleet.owners.GiveUp(ctx, cell)
		return errHoldsNoObjects
	}
	return n.cells.alarms.notes.Take(ctx, cell, atMs)
}

var errHoldsNoObjects = errors.New("this server holds no objects")

func (a *alarms) started(cell string, err error) {
	switch {
	case err == nil:
		a.notes.Started(cell)
	case ownStartFailure(err):
		a.notes.StartFailed(cell)
	}
}

func ownStartFailure(err error) bool {
	kind, named := cellhost.KindOf(err)
	return named && kind == wire.ErrorKind_ERROR_KIND_RUNTIME_FAILED
}

func (a *alarms) lookAgain() {
	if a != nil {
		a.notes.LookAgain()
	}
}

func alarmAnswer(err error) error {
	if kind, named := cellhost.KindOf(err); named && kind == wire.ErrorKind_ERROR_KIND_CELL_OVERLOADED {
		return fmt.Errorf("%w: %w", actor.ErrAlarmNotAdmitted, err)
	}
	if errors.Is(err, cellhost.ErrEngineLost) {
		return fmt.Errorf("%w: %w", actor.ErrAlarmEngineLost, err)
	}
	return err
}
