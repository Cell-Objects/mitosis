package dial

import (
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"sync"
	"time"
)

const (
	refusalWindow = 10 * time.Second
	refusalBurst  = 20
)

type refusals struct {
	log *slog.Logger
	now func() time.Time

	mu         sync.Mutex
	start      time.Time
	logged     int
	suppressed uint64
	last       string
	flushing   bool
}

func (r *refusals) note(err error, dialing bool) {
	var denied *Denied
	if r == nil || !errors.As(err, &denied) {
		return
	}
	t := denied.Target
	channel := string(t.Channel)
	switch {
	case t.Channel == Fetch && dialing:
		channel = "fetch-connect"
	case t.Channel == Fetch && t.Redirect:
		channel = "fetch-redirect"
	case t.Channel == Fetch:
		channel = "fetch"
	case t.Channel == R2Open && dialing:
		channel = "r2-open-connect"
	}
	dash := func(s string) string {
		if s == "" {
			return "-"
		}
		return s
	}
	ip := "-"
	if denied.Addr.IsValid() {
		ip = denied.Addr.Addr().String()
	}
	example := fmt.Sprintf("channel=%s host=%s port=%d ip=%s reason=%s", channel, t.Host, t.Port, ip, denied.Why)
	if t.From != "" {
		example += " from=" + t.From
	}

	r.mu.Lock()
	now := r.now()
	var summary func()
	if r.start.IsZero() || now.Sub(r.start) >= refusalWindow {
		summary = r.takeSummary()
		r.start, r.logged = now, 0
	}
	write := r.logged < refusalBurst
	if write {
		r.logged++
	} else {
		r.suppressed++
		r.last = example
		if !r.flushing {
			r.flushing = true
			time.AfterFunc(refusalWindow-now.Sub(r.start), r.flush)
		}
	}
	r.mu.Unlock()
	if summary != nil {
		summary()
	}
	if write {
		var advice []any
		if entry := denied.entry(); entry != "" {
			advice = []any{"advice", "to open it, add " + entry + " to " + AllowVar}
		}
		r.log.Warn("worker egress refused", append([]any{
			"event", "egress_refused", "channel", channel, "scheme", dash(t.Scheme),
			"host", bare(t.Host), "port", strconv.Itoa(int(t.Port)), "ip", bare(ip), "reason", bare(denied.Why), "from", dash(t.From),
		}, advice...)...)
	}
}

type bare string

func (b bare) String() string { return string(b) }

func (r *refusals) takeSummary() func() {
	if r.suppressed == 0 {
		return nil
	}
	count, last := r.suppressed, r.last
	r.suppressed, r.last = 0, ""
	return func() {
		r.log.Warn("worker egress refusals not logged one by one", "event", "egress_refused_suppressed",
			"suppressed", count, "window_s", int(refusalWindow/time.Second), "last", bare(last))
	}
}

func (r *refusals) flush() {
	r.mu.Lock()
	r.flushing = false
	summary := r.takeSummary()
	r.mu.Unlock()
	if summary != nil {
		summary()
	}
}
