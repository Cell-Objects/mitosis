package fetch

import (
	"errors"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/alarm/fleetclock"
)

var errLetGo = errors.New("the connection is let go before its origin closes it")

func announced(header http.Header) (time.Duration, bool) {
	for _, line := range header.Values("Keep-Alive") {
		for part := range strings.SplitSeq(line, ",") {
			name, value, _ := strings.Cut(part, "=")
			if !strings.EqualFold(strings.TrimSpace(name), "timeout") {
				continue
			}
			seconds, err := strconv.ParseUint(strings.Trim(strings.TrimSpace(value), `"`), 10, 31)
			return time.Duration(seconds) * time.Second, err == nil
		}
	}
	return 0, false
}

func restOf(timeout, margin time.Duration) time.Duration { return max(timeout-margin, timeout/2) }

func (c *originConn) given() (use int, gone bool) {
	c.resting.Lock()
	defer c.resting.Unlock()
	c.uses++
	if c.rest != nil {
		c.rest.Stop()
		c.rest = nil
		if fleetclock.Now().After(c.restsUntil) {
			c.letGo.Store(true)
		}
	}
	return c.uses, c.letGo.Load() || c.broken.Load()
}

func (c *originConn) rests(use int, d time.Duration, conn net.Conn) {
	d = max(d-c.SinceData(), 0)
	c.resting.Lock()
	defer c.resting.Unlock()
	if c.uses != use {
		return
	}
	select {
	case <-c.closed:
		return
	default:
	}
	if c.rest != nil {
		c.rest.Stop()
	}
	c.restsUntil = fleetclock.Now().Add(d)
	c.rest = time.AfterFunc(d, func() {
		c.resting.Lock()
		mine := c.uses == use
		if mine {
			c.letGo.Store(true)
		}
		c.resting.Unlock()
		if mine {
			_ = conn.Close()
		}
	})
}
