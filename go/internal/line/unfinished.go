package line

import (
	"cmp"
	"errors"
	"io"
	"log/slog"
	"slices"
	"sync"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
	policyline "github.com/Cell-Objects/mitosis-go/go/internal/policy/line"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
)

const (
	FreeBytes  = 16 << 10
	step       = 64 << 10
	smallShare = 1 << 20
	lookEvery  = 100 * time.Millisecond
)

var errEnded = errors.New("the share was given back")

var ErrNoRoom = errors.New("the node holds as much that has not arrived whole as it may; try again later")

type Unfinished struct {
	what  string
	limit int64
	spare int64
	rests time.Duration
	log   *slog.Logger
	told  logline.Minute

	mu           sync.Mutex
	held         int64
	shares       map[*Share]struct{}
	began        time.Time
	refused, cut uint64
}

func NewUnfinished(what string, limit int64, rests time.Duration, log *slog.Logger) *Unfinished {
	return &Unfinished{what: what, limit: limit, spare: limit / 16, rests: rests, log: log, shares: map[*Share]struct{}{}}
}

func NewPlaces(what string, places int, rests time.Duration, log *slog.Logger) *Unfinished {
	u := NewUnfinished(what, int64(places), rests, log)
	u.spare = 0
	return u
}

type Usage struct {
	Held    int64  `json:"held"`
	Limit   int64  `json:"limit"`
	Refused uint64 `json:"refused"`
	Cut     uint64 `json:"cut,omitempty"`
}

func (u *Unfinished) Usage() Usage {
	u.mu.Lock()
	defer u.mu.Unlock()
	return Usage{Held: u.held, Limit: u.limit, Refused: u.refused, Cut: u.cut}
}

type Share struct {
	of      *Unfinished
	cut     func(error)
	listens func() time.Duration

	held   int64
	over   error
	toStep int
	rested time.Duration
	began  time.Time
}

func (u *Unfinished) Begin(cut func(error)) *Share { return &Share{of: u, cut: cut, toStep: step} }

func (u *Unfinished) Owing(rest func() time.Duration, cut func(error)) *Share {
	return &Share{of: u, cut: cut, listens: rest}
}

func (s *Share) Take(n int64) error {
	if s == nil {
		return nil
	}
	u := s.of
	u.mu.Lock()
	limit := u.limit
	if s.held+n > smallShare {
		limit -= limit / 4
	}
	var gone []*Share
	if s.over == nil && n > 0 && u.held+n > limit {
		gone = u.clearLocked(n, limit)
	}
	switch {
	case s.over != nil || n == 0:
	case u.held+n > limit:
		u.refused++
		s.endLocked(ErrNoRoom)
	default:
		s.held += n
		u.held += n
		u.shares[s] = struct{}{}
	}
	over := s.over
	u.mu.Unlock()
	for _, g := range gone {
		g.cut(policyline.OwnLimit{Whose: policyline.GaveWay})
	}
	if len(gone) > 0 || errors.Is(over, ErrNoRoom) {
		u.tell()
	}
	return over
}

func (s *Share) Give(n int64) {
	u := s.of
	u.mu.Lock()
	defer u.mu.Unlock()
	n = min(n, s.held)
	s.held -= n
	u.held -= n
	if s.held == 0 {
		delete(u.shares, s)
	}
}

func (u *Unfinished) tell() {
	if quiet, due := u.told.Due(); due {
		now := u.Usage()
		u.log.Warn("what the visitors hold together is at its limit; those who rest give way, or new ones are refused",
			"event", "visitor_unfinished_full", "what", u.what, "limit", now.Limit, "refused", now.Refused, "cut", now.Cut, "not_logged", quiet)
	}
}

func (u *Unfinished) clearLocked(n, limit int64) []*Share {
	limit -= u.spare
	if !u.began.IsZero() && time.Since(u.began) < lookEvery {
		return nil
	}
	type resting struct {
		share *Share
		rest  time.Duration
	}
	var all []resting
	for s := range u.shares {
		if rest := s.restLocked(); rest >= u.rests {
			all = append(all, resting{s, rest})
		}
	}
	slices.SortFunc(all, func(a, b resting) int { return cmp.Compare(b.rest, a.rest) })
	var gone []*Share
	for _, r := range all {
		if u.held+n <= limit {
			break
		}
		r.share.endLocked(policyline.OwnLimit{Whose: policyline.GaveWay})
		gone = append(gone, r.share)
	}
	u.cut += uint64(len(gone))
	if u.held+n > limit {
		u.began = time.Now()
	}
	return gone
}

func (s *Share) restLocked() time.Duration {
	if s.listens != nil {
		return s.listens()
	}
	if s.began.IsZero() {
		return s.rested
	}
	return s.rested + time.Since(s.began)
}

func (s *Share) Waits() {
	if s == nil {
		return
	}
	s.of.mu.Lock()
	defer s.of.mu.Unlock()
	if s.began.IsZero() {
		s.began = time.Now()
	}
}

func (s *Share) Moved(n int) {
	if s == nil {
		return
	}
	s.of.mu.Lock()
	defer s.of.mu.Unlock()
	s.rested, s.began = s.restLocked(), time.Time{}
	if s.toStep -= n; s.toStep <= 0 {
		s.rested, s.toStep = 0, step
	}
}

func (s *Share) End() {
	if s == nil {
		return
	}
	s.of.mu.Lock()
	defer s.of.mu.Unlock()
	s.endLocked(errEnded)
}

func (s *Share) endLocked(why error) {
	if s.over == nil {
		s.over = why
	}
	s.of.held -= s.held
	s.held = 0
	delete(s.of.shares, s)
}

func (s *Share) ReadAll(from io.Reader, large func() error) ([]byte, error) {
	return io.ReadAll(&paid{share: s, from: from, free: FreeBytes, large: large})
}

type paid struct {
	share *Share
	from  io.Reader
	free  int
	large func() error
}

func (p *paid) Read(b []byte) (int, error) {
	if p.free > 0 {
		n, err := p.from.Read(b[:min(len(b), p.free)])
		p.free -= n
		return n, err
	}
	if p.large != nil {
		if err := p.large(); err != nil {
			return 0, err
		}
		p.large = nil
	}
	p.share.Waits()
	n, err := p.from.Read(b)
	p.share.Moved(n)
	if outcome.Ended(err) {
		p.share.Moved(step)
	}
	if over := p.share.Take(int64(n)); over != nil {
		return n, over
	}
	return n, err
}
