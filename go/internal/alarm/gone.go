package alarm

import (
	"cmp"
	"context"
	"slices"
	"time"
)

func (s *Notes) Alive(servers []string) {
	select {
	case s.samples <- servers:
	default:
	}
}

func (s *Notes) followFleet(ctx context.Context) {
	s.adoptFrom(ctx, func(node string) bool { return node == s.Node })
	everyMinute := time.NewTicker(period(s.AdoptMs))
	defer everyMinute.Stop()
	var before []string
	look := true
	for {
		select {
		case <-ctx.Done():
			return
		case <-everyMinute.C:
			if !s.Adopt(ctx) {
				look = true
			}
		case alive := <-s.samples:
			alive = append(slices.Clone(alive), s.Node)
			left := func(node string) bool { return !slices.Contains(alive, node) && heir(node, alive) == s.Node }
			if look || slices.ContainsFunc(before, left) {
				done, waits := s.adoptFrom(ctx, func(node string) bool { return node == s.Node || left(node) })
				look = !done || waits
			}
			before = alive
		}
	}
}

func heir(gone string, alive []string) string {
	first, next := "", ""
	for _, node := range alive {
		if first == "" || node < first {
			first = node
		}
		if node > gone && (next == "" || node < next) {
			next = node
		}
	}
	return cmp.Or(next, first)
}
