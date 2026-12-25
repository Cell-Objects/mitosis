package ownership

import (
	"sync"

	"github.com/Cell-Objects/mitosis-go/go/internal/core/arith"
)

const LostRecordHoldMs = 10_000

type lostRecords struct {
	monoMs func() uint64

	mu    sync.Mutex
	until map[string]uint64
}

func (l *lostRecords) held(cell string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	until, found := l.until[cell]
	if !found {
		return false
	}
	if l.monoMs() < until {
		return true
	}
	delete(l.until, cell)
	return false
}

func (l *lostRecords) hold(cell string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.monoMs()
	for other, until := range l.until {
		if now >= until {
			delete(l.until, other)
		}
	}
	if l.until == nil {
		l.until = map[string]uint64{}
	}
	l.until[cell] = arith.SatAddU64(now, LostRecordHoldMs)
}
