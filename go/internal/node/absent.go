package node

import (
	"context"
	"errors"
	"net/http"
	"strings"

	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/scope"
	"github.com/Cell-Objects/mitosis-go/go/internal/ingress"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/cellscope"
)

func (n *Node) PauseRebalance(paused bool) bool {
	n.cells.fleet.live.RebalancePaused.Store(paused)
	return true
}

func (n *Node) CellScope(id string) (string, error) {
	if !cellscope.ValidCellScope(id) {
		return "", errors.New("cell id is not a well-formed scope")
	}
	if n.slots != nil && n.slots.dedicated() {
		if strings.Contains(id, ":") {
			_, err := n.slots.forCell(id)
			return id, err
		}
		parsed, ok := scope.ParseObjectID(id)
		if ok {
			for _, slot := range n.slots.ordered {
				if g := slot.current.Load(); g != nil {
					for _, class := range g.worker.GetDoClasses() {
						if parsed.InNamespace(scope.AppNamespaceKey(slot.id, class)) {
							return class + ":" + id, nil
						}
					}
				}
			}
		}
		return "", errors.New("no configured app class owns the object ID")
	}
	if strings.Contains(id, ":") {
		return id, nil
	}
	current := n.current.Load()
	if current == nil || current.class == "" {
		return "", errors.New("a bare cell id requires exactly one configured Durable Object class")
	}
	if scope := current.class + ":" + id; cellscope.ValidCellScope(scope) {
		return scope, nil
	}
	return "", errors.New("cell id is not a well-formed scope")
}

func (n *Node) Evict(ctx context.Context, cell string) ingress.Eviction {
	_, err := n.cells.handle.Evict(ctx, cell)
	return evictionOf(err)
}

func evictionOf(err error) ingress.Eviction {
	if err == nil {
		return ingress.Eviction{Status: http.StatusOK}
	}
	var refused core.EvictError
	if !errors.As(err, &refused) {
		refused = core.EvictErrorFailed{Failure: core.EvictFailureReplyLost}
	}
	status := http.StatusInternalServerError
	switch e := refused.(type) {
	case core.EvictErrorRefused:
		status = http.StatusConflict
		if e.Refusal == core.EvictRefusalNodeUnavailable || e.Refusal == core.EvictRefusalConcurrencyLimit {
			status = http.StatusServiceUnavailable
		}
	case core.EvictErrorCancelled:
		status = http.StatusConflict
	case core.EvictErrorFailed:
		if e.Failure == core.EvictFailureActorUnavailable {
			status = http.StatusServiceUnavailable
		}
	}
	return ingress.Eviction{Status: status, Kind: refused.Kind(), Reason: refused.Reason()}
}

func (n *Node) Probe(challenge string) ([]byte, error) {
	return n.cells.probe.respond(n.config.Name, n.config.Advertise, challenge)
}
