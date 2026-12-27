package explorer

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/Cell-Objects/mitosis-go/go/internal/deploy"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/protocol"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/scope"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
	"github.com/Cell-Objects/mitosis-go/go/internal/replica/store"
)

type Live struct {
	Script   string
	ScriptOf map[string]string
	Broken   []error
	id       func(name string) string
}

func (l Live) Classes() []string { return slices.Sorted(maps.Keys(l.ScriptOf)) }

func (e *Explorer) pointer(ctx context.Context, app scope.App) outcome.Read[protocol.DeployPointer] {
	body, found, err := outcome.Get(store.Lookup(ctx, e.bucket, e.prefix+app.Folder()+"deploy/current.json"))
	if err != nil || !found {
		return outcome.FromLookup(protocol.DeployPointer{}, false, err)
	}
	pointer, err := protocol.DecodeDeployPointer(body)
	if err != nil {
		return outcome.Failed[protocol.DeployPointer]{Err: fmt.Errorf("decode deploy/current.json: %w", err)}
	}
	return outcome.Found[protocol.DeployPointer]{Value: pointer}
}

func (e *Explorer) Live(ctx context.Context, app scope.App) outcome.Read[Live] {
	pointer, found, err := outcome.Get(e.pointer(ctx, app))
	if err != nil || !found {
		return outcome.FromLookup(Live{}, false, err)
	}
	folder := e.prefix + app.Folder()
	live := Live{Script: pointer.ScriptName.UnwrapOr(""), ScriptOf: map[string]string{}, id: pointer.ID}
	if live.Script == "" {
		return outcome.Failed[Live]{Err: errors.New("deploy/current.json names no script")}
	}
	all := pointer.Scripts()
	for _, name := range slices.Sorted(maps.Keys(all)) {
		script := all[name]
		body, found, err := outcome.Get(store.Lookup(ctx, e.bucket, folder+script.Prefix+"/manifest.json"))
		switch {
		case err != nil:
			return outcome.Failed[Live]{Err: err}
		case !found:
			live.Broken = append(live.Broken, fmt.Errorf("the live version %s of %s has no manifest.json", script.Version, name))
			continue
		}
		manifest, err := protocol.DecodeManifest(body)
		if err != nil {
			live.Broken = append(live.Broken, fmt.Errorf("decode the manifest of version %s of %s: %w", script.Version, name, err))
			continue
		}
		for _, class := range manifest.DoClasses {
			if !deploy.IsReservedClass(class) {
				live.ScriptOf[class] = name
			}
		}
	}
	return outcome.Found[Live]{Value: live}
}
