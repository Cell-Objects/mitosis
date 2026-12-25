package node

import (
	"strings"
	"sync"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/engine/wire"
)

const cpuLimitQuiet = time.Minute

type cpuLimits struct {
	mu     sync.Mutex
	counts map[string]uint64
	said   map[string]cpuLimitSaid
}

type cpuLimitSaid struct {
	at      time.Time
	skipped uint64
}

func (c *cpuLimits) hit(kind, who string, now time.Time) (write bool, skipped uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.counts == nil {
		c.counts, c.said = map[string]uint64{}, map[string]cpuLimitSaid{}
	}
	c.counts[kind]++
	last, known := c.said[who]
	if known && now.Sub(last.at) < cpuLimitQuiet {
		last.skipped++
		c.said[who] = last
		return false, 0
	}
	for other, said := range c.said {
		if now.Sub(said.at) >= cpuLimitQuiet {
			delete(c.said, other)
		}
	}
	c.said[who] = cpuLimitSaid{at: now}
	return true, last.skipped
}

func (c *cpuLimits) view() map[string]uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	view := map[string]uint64{}
	for kind, count := range c.counts {
		view[kind] = count
	}
	return view
}

func (n *Node) cpuLimitHit(hit *wire.CpuLimitHit) {
	kind := strings.ToLower(strings.TrimPrefix(hit.GetKind().String(), "INVOCATION_KIND_"))
	who := hit.GetCell()
	if who == "" {
		who = "worker " + hit.GetScript()
	}
	write, skipped := n.cpuLimits.hit(kind, who, time.Now())
	if !write {
		return
	}
	text := "an invocation used up its CPU limit and was ended"
	if hit.GetCell() != "" {
		text = "an object used up its CPU limit since its last event and was reset"
	}
	n.log.Warn(text, "event", "cpu_limit_exceeded", "cell", hit.GetCell(), "script", hit.GetScript(), "kind", kind,
		"used_ms", hit.GetUsedMs(), "limit_ms", hit.GetLimitMs(), "left_out", skipped)
}
