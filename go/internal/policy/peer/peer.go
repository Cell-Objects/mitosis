package peer

import "github.com/Cell-Objects/mitosis-go/go/internal/core/arith"

func ValidIdentity(id string) bool {
	if id == "" || len(id) > 128 || id == "." || id == ".." {
		return false
	}
	for i := 0; i < len(id); i++ {
		b := id[i]
		if !arith.IsASCIIAlnum(b) && b != '_' && b != '-' && b != '.' {
			return false
		}
	}
	return true
}

func WithinClockWindow(now, timestamp, window uint64) bool {
	diff := now - timestamp
	if timestamp > now {
		diff = timestamp - now
	}
	return diff <= window
}

func ReplayEntryExpired(now, seenMs, retention uint64) bool {
	if now < seenMs {
		return false
	}
	return now-seenMs > retention
}
