package logline

import (
	"sync"
	"time"
)

type Minute struct {
	mu    sync.Mutex
	began time.Time
	quiet uint64
}

func (m *Minute) Due() (quiet uint64, due bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.began.IsZero() && time.Since(m.began) < time.Minute {
		m.quiet++
		return 0, false
	}
	quiet, m.quiet = m.quiet, 0
	m.began = time.Now()
	return quiet, true
}
