package node

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"strings"

	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/deploy"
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
	class, instance, named := strings.Cut(id, ":")
	if !named {
		class, instance = "", id
	}
	parsed, isID := scope.ParseObjectID(instance)
	if isID {
		instance = parsed.String()
	}
	var err error
	switch pool := n.slots.dedicated(); {
	case pool && named:
		_, err = n.slots.forCell(class + ":" + instance)
	case pool:
		class, err = n.slots.classOfID(parsed)
	case named:
		err = n.knownClass(class)
	default:
		class, err = n.onlyClass()
	}
	if err != nil {
		return "", err
	}
	if scope := class + ":" + instance; cellscope.ValidCellScope(scope) {
		return scope, nil
	}
	return "", errors.New("cell id is not a well-formed scope")
}

func (n *Node) onlyClass() (string, error) {
	if g := n.first.current.Load(); g != nil {
		if class := g.onlyClass(); class != "" {
			return class, nil
		}
	}
	return "", errors.New("a bare cell id requires exactly one configured Durable Object class")
}

func (n *Node) knownClass(class string) error {
	if scope.RuntimeClassOf(class).Shared() {
		return nil
	}
	own := []string{}
	if g := n.first.current.Load(); g != nil {
		if g.classes[class] != nil {
			return nil
		}
		own = slices.DeleteFunc(slices.Sorted(maps.Keys(g.classes)), deploy.IsReservedClass)
	}
	return fmt.Errorf("%w: the application has no class %q, its classes are: %s", ingress.ErrUnknownObject, class, cmp.Or(strings.Join(own, ", "), "none"))
}

func (p *appSlots) classOfID(id scope.ObjectID) (class string, err error) {
	for _, slot := range p.ordered {
		g := slot.current.Load()
		if g == nil {
			continue
		}
		for _, s := range g.scripts {
			for _, class := range s.worker.GetDoClasses() {
				if id.InNamespace(slot.app.Namespace("", class)) {
					return class, nil
				}
			}
		}
	}
	return "", fmt.Errorf("%w: no configured app class owns the object ID", ingress.ErrUnknownObject)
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
