package node

import (
	"runtime/metrics"
	"sync"
)

type allocatorStats struct {
	AllocatedBytes uint64 `json:"allocated_bytes"`
	ActiveBytes    uint64 `json:"active_bytes"`
	ResidentBytes  uint64 `json:"resident_bytes"`
	MappedBytes    uint64 `json:"mapped_bytes"`
	RetainedBytes  uint64 `json:"retained_bytes"`
}

var (
	heapMu      sync.Mutex
	heapClasses = []metrics.Sample{
		{Name: "/memory/classes/heap/objects:bytes"},
		{Name: "/memory/classes/heap/unused:bytes"},
		{Name: "/memory/classes/heap/free:bytes"},
		{Name: "/memory/classes/heap/released:bytes"},
		{Name: "/memory/classes/total:bytes"},
	}
)

func readAllocator() allocatorStats {
	heapMu.Lock()
	defer heapMu.Unlock()
	metrics.Read(heapClasses)
	var v [5]uint64
	for i, sample := range heapClasses {
		if sample.Value.Kind() == metrics.KindUint64 {
			v[i] = sample.Value.Uint64()
		}
	}
	objects, unused, free, released, total := v[0], v[1], v[2], v[3], v[4]
	return allocatorStats{
		AllocatedBytes: objects, ActiveBytes: objects + unused, ResidentBytes: objects + unused + free,
		MappedBytes: total, RetainedBytes: released,
	}
}
