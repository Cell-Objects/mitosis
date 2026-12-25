package deploy

import (
	"errors"
	"fmt"

	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/protocol"
)

func (p *project) runnable() error {
	declared, _ := member(p.metadata, "bindings")
	bindings, _ := declared.([]any)
	for _, binding := range bindings {
		if kind, _ := textMember(binding, "type"); kind == "worker_loader" {
			return errors.New("`cellobjects deploy` does not support these config keys: worker_loaders.\n" +
				"Deploy this project with Wrangler instead, or remove them.")
		}
	}
	if err := protocol.ValidateRequiredFeatures(requiredFeatures(p, false)); err != nil {
		return err
	}
	for _, binding := range bindings {
		kind, _ := textMember(binding, "type")
		target, _ := textMember(binding, "service")
		if kind == "service" && target != p.scriptName {
			name, _ := textMember(binding, "name")
			return fmt.Errorf("service binding %s names `service` %s; this cellobjects build runs one script "+
				"per deployment, so a service binding must name %s", name, quoted(target), p.scriptName)
		}
	}
	return nil
}
