package optoken

import (
	"context"
	"crypto/subtle"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"time"
	"unicode/utf8"
)

const (
	reportPeriod = 10 * time.Second
	maxSamples   = 5
	maxPathRunes = 120
)

type Gate struct {
	bearer string

	mu      sync.Mutex
	refused uint64
	total   uint64
	unnamed uint64
	samples []sample
}

type sample struct {
	request string
	count   uint64
}

func New(token string) *Gate {
	if token == "" {
		return &Gate{}
	}
	return &Gate{bearer: "Bearer " + token}
}

func (g *Gate) Admit(r *http.Request) bool {
	if g == nil || g.bearer == "" {
		return true
	}
	presented := r.Header["Authorization"]
	if len(presented) > 0 && subtle.ConstantTimeCompare([]byte(presented[0]), []byte(g.bearer)) == 1 {
		delete(r.Header, "Authorization")
		return true
	}
	g.record(r.Method, r.URL.Path, len(presented) > 0)
	return false
}

func (g *Gate) Authorize(header http.Header) bool {
	if g == nil || g.bearer == "" {
		return false
	}
	header["Authorization"] = []string{g.bearer}
	return true
}

func (g *Gate) record(method, path string, presented bool) {
	if utf8.RuneCountInString(path) > maxPathRunes {
		path = string([]rune(path)[:maxPathRunes])
	}
	header := "no Authorization"
	if presented {
		header = "a wrong Authorization"
	}
	request := fmt.Sprintf("%s %s (%s)", method, path, header)
	g.mu.Lock()
	defer g.mu.Unlock()
	g.refused++
	g.total++
	for i := range g.samples {
		if g.samples[i].request == request {
			g.samples[i].count++
			return
		}
	}
	if len(g.samples) < maxSamples {
		g.samples = append(g.samples, sample{request, 1})
	} else {
		g.unnamed++
	}
}

func (g *Gate) report(log *slog.Logger) {
	g.mu.Lock()
	refused, total, unnamed, samples := g.refused, g.total, g.unnamed, g.samples
	g.refused, g.unnamed, g.samples = 0, 0, nil
	g.mu.Unlock()
	if refused == 0 {
		return
	}
	var parts []string
	for _, s := range samples {
		parts = append(parts, fmt.Sprintf("%s x%d", s.request, s.count))
	}
	if unnamed > 0 {
		parts = append(parts, fmt.Sprintf("%d more not named", unnamed))
	}
	log.Warn("internal listener refused requests without the operator token (CELLOBJECTS_OPERATOR_TOKEN)",
		"event", "operator_token_refused", "refused", refused, "total", total, "requests", strings.Join(parts, "; "))
}

func (g *Gate) Run(ctx context.Context, log *slog.Logger) {
	ticker := time.NewTicker(reportPeriod)
	defer ticker.Stop()
	defer g.report(log)
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			g.report(log)
		}
	}
}
