package leases

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"sync"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/records"
	"github.com/Cell-Objects/mitosis-go/go/internal/trace"
)

type ownLog struct {
	mu      sync.Mutex
	seq     uint64
	log     *records.NodeLog
	applied uint64
	changed chan struct{}
}

func cloneLog(log *records.NodeLog) *records.NodeLog {
	if log == nil {
		return nil
	}
	clone := *log
	clone.Ensemble = slices.Clone(log.Ensemble)
	if log.Claimant != nil {
		clone.Claimant = new(*log.Claimant)
	}
	if log.ClaimedMs != nil {
		clone.ClaimedMs = new(*log.ClaimedMs)
	}
	return &clone
}

func (l *ownLog) snapshot() (uint64, *records.NodeLog) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.seq, cloneLog(l.log)
}

func (l *ownLog) landed(seq uint64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if seq <= l.applied {
		if trace.Fleet.On() {
			trace.Fleet.Event(context.Background(), "fleet.leases.own_log.landed", slog.Uint64("seq", seq),
				slog.Uint64("applied", l.applied), trace.Outcome("already_applied"))
		}
		return
	}
	if trace.Fleet.On() {
		trace.Fleet.Event(context.Background(), "fleet.leases.own_log.landed", slog.Uint64("seq", seq),
			slog.Uint64("from", l.applied), slog.Uint64("to", seq), trace.Outcome("advanced"))
	}
	l.applied = seq
	close(l.changed)
	l.changed = make(chan struct{})
}

func (s *Store) SetOwnLog(log *records.NodeLog) uint64 {
	s.log.mu.Lock()
	defer s.log.mu.Unlock()
	s.log.seq++
	s.log.log = cloneLog(log)
	if trace.Fleet.On() {
		trace.Fleet.Event(context.Background(), "fleet.leases.own_log.set", slog.String("node", s.o.Node),
			slog.Uint64("seq", s.log.seq), slog.Uint64("applied", s.log.applied), slog.Bool("has_log", log != nil),
			trace.In(log))
	}
	return s.log.seq
}

func (s *Store) OwnLog() *records.NodeLog {
	_, log := s.log.snapshot()
	return log
}

func (s *Store) AppliedLog() (applied uint64, changed <-chan struct{}) {
	s.log.mu.Lock()
	defer s.log.mu.Unlock()
	return s.log.applied, s.log.changed
}

func (s *Store) Closed() <-chan struct{} { return s.ctx.Done() }

func (s *Store) WaitApplied(ctx context.Context, seq uint64) (err error) {
	if trace.Fleet.On() {
		began := time.Now()
		defer func() {
			outcome := "applied"
			switch {
			case errors.Is(err, ErrClosed):
				outcome = "closed"
			case err != nil:
				outcome = "gave_up"
			}
			trace.Fleet.Event(ctx, "fleet.leases.wait_applied", slog.String("node", s.o.Node), slog.Uint64("seq", seq),
				trace.Outcome(outcome), trace.Dur(time.Since(began)), trace.Err(err))
		}()
	}
	for {
		s.log.mu.Lock()
		applied, changed := s.log.applied, s.log.changed
		s.log.mu.Unlock()
		if applied >= seq {
			return nil
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return ctx.Err()
		case <-s.ctx.Done():
			return ErrClosed
		}
	}
}
