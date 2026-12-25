package leader

import (
	"context"
	"fmt"
	"log/slog"
	"sync/atomic"

	"github.com/Cell-Objects/mitosis-go/go/internal/core/ordered"
	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
	"github.com/Cell-Objects/mitosis-go/go/internal/logtier"
	"github.com/Cell-Objects/mitosis-go/go/internal/nodelog/leader/record"
	"github.com/Cell-Objects/mitosis-go/go/internal/nodelog/wire"
	"github.com/Cell-Objects/mitosis-go/go/internal/testhooks"
)

type Entry struct {
	Cell  string
	Epoch uint64
	TXID  uint64
	Bytes []byte
}

type Round struct {
	ctx         context.Context
	cancel      context.CancelFunc
	done        chan struct{}
	last        uint64
	durable     bool
	reservation *atomic.Int64
	released    atomic.Bool
}

func newRound(ctx context.Context, reservation *atomic.Int64) *Round {
	ctx, cancel := context.WithCancel(ctx)
	return &Round{ctx: ctx, cancel: cancel, done: make(chan struct{}), reservation: reservation}
}

func (r *Round) resolve(last uint64, durable bool) *Round {
	r.last, r.durable = last, durable
	close(r.done)
	r.cancel()
	return r
}

func (r *Round) Done() <-chan struct{} { return r.done }

func (r *Round) Wait(ctx context.Context) (last uint64, durable bool) {
	select {
	case <-r.done:
	case <-ctx.Done():
		return 0, false
	}
	if !r.durable || r.released.Load() {
		return 0, false
	}
	return r.last, true
}

func (r *Round) Release() {
	if r.released.Swap(true) {
		return
	}
	r.cancel()
	if r.reservation != nil {
		r.reservation.Add(-1)
	}
}

type shipper struct {
	session  string
	live     *record.Live
	record   logtier.LogRecord
	members  []Member
	lanes    Lanes
	pipeline int
	endLanes context.CancelFunc
	log      *slog.Logger

	seq         uint64
	activated   atomic.Bool
	degraded    atomic.Bool
	outstanding atomic.Int64
}

func (s *shipper) active() bool { return !s.degraded.Load() }

func (s *shipper) inFlight() bool { return s.outstanding.Load() > 0 }

func (s *shipper) degrade(why string) {
	if !s.degraded.Swap(true) {
		s.log.Warn("log ensemble degraded; acks ride the bucket", "epoch", s.record.Epoch, "why", why)
	}
}

func (s *shipper) ship(owner *tasks, batch []Entry, coveredSeq uint64, proven func()) *Round {
	if len(s.members) == 0 || len(batch) == 0 {
		return newRound(owner.ctx, nil).resolve(0, false)
	}
	s.outstanding.Add(1)
	round := newRound(owner.ctx, &s.outstanding)
	if s.degraded.Load() {
		return round.resolve(0, false)
	}
	entries := make([]wire.Entry, len(batch))
	for at, entry := range batch {
		s.seq++
		entries[at] = wire.Entry{Seq: s.seq, Cell: entry.Cell, CellEpoch: entry.Epoch, Txid: entry.TXID, Bytes: entry.Bytes}
	}
	last := s.seq
	answers := s.lanes.Submit(&wire.AppendReq{
		Leader:     s.session,
		Epoch:      s.record.Epoch,
		TruncateTo: coveredSeq,
		Entries:    entries,
	})
	var cells func() []string
	var describe func() string
	if testhooks.Enabled {
		cells = func() []string { return entryCells(batch) }
		describe = func() string {
			return fmt.Sprintf("session=%s log_epoch=%d first_seq=%d last_seq=%d", s.session, s.record.Epoch, last-uint64(len(batch))+1, last)
		}
	}
	collect := func() {
		durable := s.collect(round.ctx, answers, last, cells, describe)
		if durable {
			testhooks.PauseCells("round.activated", cells, describe)
			proven()
		}
		round.resolve(last, durable)
	}
	if !owner.run(collect) {
		s.degrade("local durability shutdown")
		round.resolve(0, false)
	}
	return round
}

func (s *shipper) collect(ctx context.Context, answers []Answer, last uint64, cells func() []string, describe func() string) bool {
	var ends ordered.OrderedMap[string, uint64]
	for _, answer := range answers {
		if reply := answer(ctx); reply.Confirmed {
			ends.Set(reply.Node, reply.End)
		}
	}
	view := logtier.LeaderView{Epoch: s.record.Epoch, Ensemble: s.record.Ensemble}
	if !logtier.AckFleetAllowed(&view, &ends, last) {
		if ctx.Err() == nil {
			s.degrade("member append failed")
		}
		return false
	}
	testhooks.PauseCells("round.confirmed", cells, describe)
	if !s.activated.Load() {
		if applied, err := s.live.Activate(ctx, s.record); !applied {
			if ctx.Err() == nil {
				s.log.Warn("fleet acknowledgements could not be recorded", "epoch", s.record.Epoch, logline.Error(err))
				s.degrade("activation transition not applied")
			}
			return false
		}
		s.activated.Store(true)
	}
	return true
}

func entryCells(batch []Entry) []string {
	cells := make([]string, len(batch))
	for at, entry := range batch {
		cells[at] = entry.Cell
	}
	return cells
}
