package ingress

import (
	"log/slog"

	"github.com/Cell-Objects/mitosis-go/go/internal/peertunnel"
)

type Number struct {
	id     peertunnel.RequestID
	logged bool
}

func NewNumber(id peertunnel.RequestID) *Number { return &Number{id: id} }

func (n *Number) In(log *slog.Logger) *slog.Logger {
	if n == nil {
		return log
	}
	n.logged = true
	return log.With("request_id", n.id)
}

func (n *Number) traced() slog.Attr {
	if n == nil {
		return slog.Attr{}
	}
	return slog.String("request_id", n.id.String())
}

func (x *exchange) number() *Number {
	if x.numbered == nil {
		x.numbered = NewNumber(x.server.config.RequestID())
	}
	return x.numbered
}
