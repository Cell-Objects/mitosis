package node

import (
	"encoding/json"
	"errors"
	"slices"
	"strings"

	"github.com/Cell-Objects/mitosis-go/go/internal/deploy"
	"github.com/Cell-Objects/mitosis-go/go/internal/engine/wire"
	policyoutcome "github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
	"github.com/Cell-Objects/mitosis-go/go/internal/r2"
)

func r2Bindings(worker *wire.Worker, bindings []json.RawMessage) ([]r2.RemoteConfig, error) {
	vars := map[string]string{}
	var remotes []map[string]any
	for _, raw := range bindings {
		var b map[string]json.RawMessage
		if json.Unmarshal(raw, &b) != nil {
			continue
		}
		text := func(field string) string {
			value, _, err := policyoutcome.Get(bindingString(b, field))
			if err != nil {
				return ""
			}
			return value
		}
		kind, name := text("type"), text("name")
		switch kind {
		case "plain_text":
			if strings.HasPrefix(name, remoteKeyPrefix) {
				vars[name] = text("text")
			}
		case "r2_remote_bucket":
			var remote map[string]any
			if err := json.Unmarshal(raw, &remote); err != nil {
				return nil, err
			}
			remotes = append(remotes, remote)
		case "r2_remote_opener":
			if !deploy.ValidBinding(name) {
				return nil, errors.New("an r2_remote_opener binding has no valid name")
			}
			worker.R2RemoteOpeners = append(worker.R2RemoteOpeners, name)
		}
	}
	configs := make([]r2.RemoteConfig, 0, len(remotes))
	for _, binding := range remotes {
		config, err := r2.RemoteConfigFromManifest(binding, vars)
		if err != nil {
			return nil, err
		}
		configs = append(configs, config)
	}
	return configs, nil
}

func (n *Node) bindRemotes(d *deployment) {
	for _, config := range d.remotes {
		bound := slices.ContainsFunc(d.worker.R2Bindings, func(b *wire.Binding) bool { return b.GetName() == config.Binding })
		if !bound {
			d.worker.R2Bindings = append(d.worker.R2Bindings, &wire.Binding{Name: config.Binding, Value: n.buckets.RegisterRemote(config)})
		}
	}
}
