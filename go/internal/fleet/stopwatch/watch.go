package stopwatch

import (
	"math"
	"strconv"
	"sync"

	"github.com/Cell-Objects/mitosis-go/go/internal/alarm"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/records"
)

type Watch struct {
	ttlMs     float64
	stopwatch func() float64
	written   bool

	mu     sync.Mutex
	seen   map[string]sighting
	pruned float64
}

type sighting struct {
	version  string
	at, last float64
	span     float64
}

const forgetAfter = 4

const forgetFloorMs = 10 * 60_000

const MarginMs = 1_000

func New(ttlMs uint64) *Watch { return NewOn(ttlMs, alarm.StopwatchMs) }

func NewOn(ttlMs uint64, stopwatch func() float64) *Watch {
	return &Watch{ttlMs: float64(ttlMs), stopwatch: stopwatch, seen: map[string]sighting{}}
}

func AsWritten(ttlMs uint64) *Watch {
	return &Watch{ttlMs: float64(ttlMs), written: true, seen: map[string]sighting{}}
}

func (w *Watch) Written() bool { return w == nil || w.written }

func (w *Watch) DurationMs() uint64 { return uint64(w.ttlMs) }

type Version struct {
	text string
	dead bool
}

func VersionOf(lease records.NodeLease) Version {
	dead := lease.Released || lease.ExpiresMs == 0
	if !lease.Held.Run.IsZero() && lease.Held.Run.String() == lease.Generation {
		return Version{text: lease.Generation + "/h" + strconv.FormatUint(lease.Held.Seq, 10), dead: dead}
	}
	return Version{text: lease.Generation + "/e" + strconv.FormatUint(lease.ExpiresMs, 10), dead: dead}
}

func (v Version) String() string { return v.text }

func (w *Watch) Sight(node string, version Version) (remainingMs float64) {
	if version.dead {
		return 0
	}
	return math.Max(w.ttlMs+MarginMs-w.sight(node, version, w.ttlMs), 0)
}

func (w *Watch) sight(key string, version Version, span float64) (elapsedMs float64) {
	now := w.stopwatch()
	w.mu.Lock()
	defer w.mu.Unlock()
	w.prune(now)
	seen, ok := w.seen[key]
	if !ok || seen.version != version.text {
		w.seen[key] = sighting{version: version.text, at: now, last: now, span: span}
		return 0
	}
	seen.last, seen.span = now, span
	w.seen[key] = seen
	return (now - seen.at) * (1 - alarm.DriftBound)
}

type Record struct {
	Key       string
	Version   Version
	ExpiresMs uint64
	HoldMs    uint64
}

func (w *Watch) Expiry(rec Record, nowMs uint64) uint64 {
	if until := w.Until(rec, nowMs); until > nowMs {
		return until
	}
	return 0
}

func (w *Watch) Until(rec Record, nowMs uint64) uint64 {
	if w.written {
		return rec.ExpiresMs
	}
	if rec.Version.dead {
		return 0
	}
	held := math.Max(w.ttlMs, float64(rec.HoldMs))
	return w.until(rec, held, w.sight(rec.Key, rec.Version, held), nowMs)
}

func (w *Watch) Peek(rec Record, nowMs uint64) uint64 {
	if w.written {
		return rec.ExpiresMs
	}
	if rec.Version.dead {
		return 0
	}
	return w.until(rec, math.Max(w.ttlMs, float64(rec.HoldMs)), w.watched(rec.Key, rec.Version), nowMs)
}

func (w *Watch) until(rec Record, held, elapsed float64, nowMs uint64) uint64 {
	left := w.ttlMs + MarginMs - elapsed
	written := math.Min(float64(rec.ExpiresMs)-float64(nowMs), held+MarginMs-elapsed)
	return uint64(math.Max(math.Ceil(float64(nowMs)+math.Max(left, written)), 0))
}

func (w *Watch) watched(key string, version Version) float64 {
	now := w.stopwatch()
	w.mu.Lock()
	defer w.mu.Unlock()
	if seen, ok := w.seen[key]; ok && seen.version == version.text {
		return (now - seen.at) * (1 - alarm.DriftBound)
	}
	return 0
}

func (w *Watch) prune(now float64) {
	if now-w.pruned < w.ttlMs {
		return
	}
	w.pruned = now
	for key, seen := range w.seen {
		if now-seen.last > max(forgetAfter*seen.span, forgetFloorMs) {
			delete(w.seen, key)
		}
	}
}

func LeaseRecord(lease records.NodeLease) Record {
	return Record{Key: lease.Node, Version: VersionOf(lease), ExpiresMs: lease.ExpiresMs}
}

func (w *Watch) Judge(lease records.NodeLease, nowMs uint64) uint64 {
	if w.written {
		return lease.ExpiresMs
	}
	return ExpiresAt(nowMs, w.Sight(lease.Node, VersionOf(lease)))
}

func ExpiresAt(nowMs uint64, remainingMs float64) uint64 {
	if remainingMs <= 0 {
		return 0
	}
	return nowMs + uint64(math.Ceil(remainingMs))
}
