package replicator

import (
	"fmt"
	"maps"
	"slices"

	"github.com/Cell-Objects/mitosis-go/go/internal/facets/place"
)

func (l *Ledger) MarkGone(facet string) error {
	if !place.IsFacet(facet) {
		return fmt.Errorf("%s is a room, and only a facet can be gone", facet)
	}
	if err := place.Check(facet); err != nil {
		return err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.gone[facet] = true
	l.forgetDeleted(facet)
	return nil
}

func (l *Ledger) Used(facet string, epoch uint64, created bool) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.isGone(facet) || created && (l.covered[cellKey{facet, epoch}] > 0 || len(l.tails[place.Room(facet)][facet]) > 0)
}

func (l *Ledger) NoteNew(facet string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.withNew[place.Room(facet)] = true
}

func (l *Ledger) RoomsWithNewFacets() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Sorted(maps.Keys(l.withNew))
}

func (l *Ledger) IsGone(name string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.isGone(name)
}

func (l *Ledger) isGone(name string) bool {
	if len(l.gone) == 0 {
		return false
	}
	if l.gone[name] {
		return true
	}
	for _, above := range place.Above(name) {
		if l.gone[above] {
			return true
		}
	}
	return false
}
