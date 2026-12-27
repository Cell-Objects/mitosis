package ingress

import (
	"net"
	"net/http"
	"sync/atomic"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/ingress/reply"
	"github.com/Cell-Objects/mitosis-go/go/internal/line"
	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
)

const (
	roomEvery  = time.Second
	quietLooks = 5
)

type visitors struct {
	limit                   int64
	every                   time.Duration
	open, sockets           atomic.Int64
	refused, socketsRefused atomic.Uint64
	told, socketsTold       logline.Minute

	crowded bool
	began   time.Time
}

type visitorListener struct {
	stallListener
	server *Server
}

func (l visitorListener) Accept() (net.Conn, error) {
	v := &l.server.visitors
	for {
		accepted, err := l.accept()
		if err != nil {
			return nil, err
		}
		v.open.Add(1)
		l.server.makeRoom()
		if v.open.Load() <= v.limit {
			accepted.visitors = v
			return accepted, nil
		}
		v.open.Add(-1)
		_ = accepted.Close()
		v.refused.Add(1)
		if quiet, due := v.told.Due(); due {
			l.server.config.Log.Warn("the visitors' connections are at their limit; new ones are closed",
				"event", "visitor_connections_full", "limit", v.limit, "not_logged", quiet)
		}
	}
}

func (s *Server) makeRoom() {
	v := &s.visitors
	switch open := v.open.Load(); {
	case open >= v.limit-v.limit/8:
		if v.began.IsZero() || time.Since(v.began) >= v.every {
			v.crowded = true
			v.began = time.Now()
			s.public.SetKeepAlivesEnabled(false)
		}
	case v.crowded && open < v.limit-v.limit*3/16 && time.Since(v.began) >= quietLooks*v.every && !s.Draining():
		v.crowded = false
		s.public.SetKeepAlivesEnabled(true)
	}
}

func (s *Server) startSocket() bool {
	v := &s.visitors
	if v.sockets.Add(1) <= v.socketLimit() {
		return true
	}
	v.sockets.Add(-1)
	v.socketsRefused.Add(1)
	if quiet, due := v.socketsTold.Due(); due {
		s.config.Log.Warn("the visitors' WebSockets are at their limit; new ones are refused",
			"event", "visitor_websockets_full", "limit", v.socketLimit(), "not_logged", quiet)
	}
	return false
}

func (s *Server) endSocket() { s.visitors.sockets.Add(-1) }

func (v *visitors) socketLimit() int64 { return v.limit - v.limit/4 }

func (s *Server) Connections() (all, sockets line.Usage) {
	v := &s.visitors
	return line.Usage{Held: v.open.Load(), Limit: v.limit, Refused: v.refused.Load()},
		line.Usage{Held: v.sockets.Load(), Limit: v.socketLimit(), Refused: v.socketsRefused.Load()}
}

func (x *exchange) tooMany(why reply.Text) {
	x.w.Header()["Retry-After"] = []string{"10"}
	x.sentence(http.StatusTooManyRequests, why)
}
