package lifecycle

import (
	"slices"
	"sync"
)

type Scope struct {
	mu    sync.Mutex
	ended bool
	cause error
	open  []*Owned
}

type Owned struct {
	scope   *Scope
	what    string
	release func(cause error)
}

func (s *Scope) Own(what string, release func(cause error)) *Owned {
	o := &Owned{scope: s, what: what, release: release}
	s.mu.Lock()
	ended, cause := s.ended, s.cause
	if !ended {
		s.open = append(s.open, o)
	}
	s.mu.Unlock()
	if ended {
		release(cause)
	}
	return o
}

func (o *Owned) HandOver() bool {
	s := o.scope
	s.mu.Lock()
	defer s.mu.Unlock()
	i := slices.Index(s.open, o)
	if i < 0 {
		return false
	}
	s.open = slices.Delete(s.open, i, i+1)
	return true
}

func (s *Scope) End(cause error) {
	s.mu.Lock()
	if s.ended {
		s.mu.Unlock()
		return
	}
	s.ended, s.cause = true, cause
	open := s.open
	s.open = nil
	s.mu.Unlock()
	for _, o := range slices.Backward(open) {
		o.release(cause)
	}
}

func (s *Scope) Open() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	names := make([]string, 0, len(s.open))
	for _, o := range s.open {
		names = append(names, o.what)
	}
	return names
}
