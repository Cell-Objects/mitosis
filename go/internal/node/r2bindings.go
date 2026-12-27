package node

import (
	"encoding/json"
	"errors"
	"slices"
	"strings"

	"github.com/Cell-Objects/mitosis-go/go/internal/deploy"
	"github.com/Cell-Objects/mitosis-go/go/internal/engine/wire"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/protocol"
	"github.com/Cell-Objects/mitosis-go/go/internal/r2"
)

func r2Bindings(worker *wire.Worker, bindings []protocol.Binding) ([]r2.RemoteConfig, error) {
	vars := map[string]string{}
	var remotes []map[string]any
	for _, b := range bindings {
		name, _ := b.Text("name")
		switch kind := b.Type(); {
		case kind == protocol.BindingPlainText && strings.HasPrefix(name, remoteKeyPrefix):
			vars[name], _ = b.Text("text")
		case kind == protocol.BindingR2RemoteBucket:
			var remote map[string]any
			if err := json.Unmarshal(b.Raw, &remote); err != nil {
				return nil, err
			}
			remotes = append(remotes, remote)
		case kind == protocol.BindingR2RemoteOpener:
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
	for _, s := range d.scripts {
		for _, config := range s.remotes {
			bound := slices.ContainsFunc(s.worker.R2Bindings, func(b *wire.Binding) bool { return b.GetName() == config.Binding })
			if !bound {
				config.App = s.worker.GetTenant()
				s.worker.R2Bindings = append(s.worker.R2Bindings, &wire.Binding{Name: config.Binding, Value: n.buckets.RegisterRemote(config)})
			}
		}
	}
}
