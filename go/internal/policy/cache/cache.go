package cache

import (
	"cmp"
	"slices"

	"github.com/Cell-Objects/mitosis-go/go/internal/core/arith"
)

type CacheEntry struct {
	LastUsedMs int64
	Bytes      uint64
}

func PlanEviction(entries []CacheEntry, maxBytes uint64) []uint {
	var total uint64
	for _, entry := range entries {
		total += entry.Bytes
	}
	if total <= maxBytes {
		return nil
	}
	order := make([]uint, len(entries))
	for i := range order {
		order[i] = uint(i)
	}
	slices.SortFunc(order, func(a, b uint) int {
		if byUse := cmp.Compare(entries[b].LastUsedMs, entries[a].LastUsedMs); byUse != 0 {
			return byUse
		}
		return cmp.Compare(b, a)
	})
	var kept uint64
	var evict []uint
	for _, i := range order {
		next := arith.SatAddU64(kept, entries[i].Bytes)
		if next <= maxBytes {
			kept = next
		} else {
			evict = append(evict, i)
		}
	}
	slices.Sort(evict)
	return evict
}
