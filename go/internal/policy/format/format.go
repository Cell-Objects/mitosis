package format

import "github.com/Cell-Objects/mitosis-go/go/internal/core/coretypes"

const BucketFormat uint16 = 2

const fieldlessFormat uint16 = 1

func FleetReads(peers []coretypes.CapacityPeer, leftOut int, nowMs uint64, format uint16) bool {
	if leftOut > 0 {
		return false
	}
	live := false
	for _, peer := range peers {
		if peer.ExpiresMs <= nowMs {
			continue
		}
		live = true
		if peer.BucketFormat.UnwrapOr(fieldlessFormat) < format {
			return false
		}
	}
	return live
}
