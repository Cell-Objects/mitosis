package deadnode

import (
	"strings"

	"github.com/Cell-Objects/mitosis-go/go/internal/core/arith"
)

const maxBackoffShift uint32 = 6

func RetryDelayMs(tickMs uint64, failureCount uint32) uint64 {
	shift := min(arith.SatSubU32(failureCount, 1), maxBackoffShift)
	return arith.SatMulU64(tickMs, uint64(1)<<shift)
}

func ParseMarkerKey(key string) (node, cell string, ok bool) {
	rest, found := strings.CutPrefix(key, "node-cells/")
	if !found {
		return "", "", false
	}
	parts := strings.SplitN(rest, "/", 3)
	if len(parts) != 3 || parts[0] == "" || parts[1] == "" || parts[2] == "" {
		return "", "", false
	}
	return parts[0], parts[2], true
}

func NodeRecordIsDead(keyNode, recordNode string, expiresMs, nowMs uint64) bool {
	return keyNode == recordNode && expiresMs <= nowMs
}
