package leases

import (
	"context"
	"fmt"
	"sync"

	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/arith"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/records"
)

type Blocked struct {
	Node, Generation, Addr string
	ExpiresInMs            uint64
	Renewed                bool
	Ahead                  bool
	Sightings              int
}

type blockedBy struct {
	mu        sync.Mutex
	last      Blocked
	etag      string
	expiresMs uint64
	seen      bool
}

func (b *blockedBy) clear() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.last, b.etag, b.expiresMs, b.seen = Blocked{}, "", 0, false
}

func (s *Store) sighted(ctx context.Context, record core.NodeLeaseRecord, live bool, wallMs uint64) {
	if !live {
		s.blocked.clear()
		return
	}
	b := &s.blocked
	b.mu.Lock()
	first := !b.seen || b.last.Generation != record.Generation
	wasRenewed := b.last.Renewed && !first
	moved := !first && record.ExpiresMs > b.expiresMs
	sightings := 1
	if !first {
		sightings = b.last.Sightings + 1
	}
	expiresIn := arith.SatSubU64(record.ExpiresMs, wallMs)
	b.last = Blocked{
		Node: s.o.Node, Generation: record.Generation, Addr: record.Addr, ExpiresInMs: expiresIn,
		Renewed: wasRenewed || moved, Ahead: s.o.TTLMs > 0 && expiresIn > s.o.TTLMs+s.o.TTLMs/2, Sightings: sightings,
	}
	b.etag, b.expiresMs, b.seen = record.Etag, record.ExpiresMs, true
	now := b.last
	b.mu.Unlock()

	args := []any{"event", "node_lease_held_by_another", "node", s.o.Node, "holder_generation", record.Generation,
		"holder_addr", record.Addr, "expires_in_ms", expiresIn, "renewed", now.Renewed, "sightings", now.Sightings}
	switch {
	case first:
		s.o.Logger.WarnContext(ctx, "node lease held by another process under this node name; waiting for it to expire. "+
			now.explain(), args...)
	case moved && !wasRenewed:
		s.o.Logger.WarnContext(ctx, "node lease renewed by another live process under this node name since the last read: "+
			"each node needs its own name (CELLOBJECTS_NODE)", args...)
	default:
		s.o.Logger.InfoContext(ctx, "node lease still held by another process under this node name", args...)
	}
}

func (b Blocked) explain() string {
	switch {
	case b.Renewed:
		return "Another live process renews it: each node needs its own name (CELLOBJECTS_NODE)."
	case b.Ahead:
		return fmt.Sprintf("It runs out %d ms from now, more than any lease of this node would: the holder's clock is "+
			"ahead of this machine's, or the record is stale. Stop the other process; if none runs, delete %s from the bucket.",
			b.ExpiresInMs, records.NodeLeaseKey(b.Node))
	default:
		return "After a crash it is this node's previous process, and it expires within a TTL; if it is renewed, " +
			"another process runs under the same name."
	}
}

func (b Blocked) Error() string {
	return fmt.Sprintf("the node lease of %s is held by another process (generation %s at %s, %d ms left when last read). %s",
		b.Node, b.Generation, b.Addr, b.ExpiresInMs, b.explain())
}

func (s *Store) Blocked() (Blocked, bool) {
	s.blocked.mu.Lock()
	defer s.blocked.mu.Unlock()
	return s.blocked.last, s.blocked.seen
}
