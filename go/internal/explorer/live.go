package explorer

import (
	"context"
	"fmt"
	"slices"

	"github.com/Cell-Objects/mitosis-go/go/internal/deploy"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/protocol"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
	"github.com/Cell-Objects/mitosis-go/go/internal/replica/store"
)

type Live struct {
	Script  string
	Classes []string
}

func (e *Explorer) Live(ctx context.Context, app string) outcome.Read[Live] {
	if err := checkApp(app); err != nil {
		return outcome.Failed[Live]{Err: err}
	}
	folder := e.prefix
	if app != "" {
		folder += "tenants/" + app + "/"
	}
	body, found, err := outcome.Get(store.Lookup(ctx, e.bucket, folder+"deploy/current.json"))
	if err != nil || !found {
		return outcome.FromLookup(Live{}, false, err)
	}
	pointer, err := protocol.DecodeDeployPointer(body)
	if err != nil {
		return outcome.Failed[Live]{Err: fmt.Errorf("decode deploy/current.json: %w", err)}
	}
	body, found, err = outcome.Get(store.Lookup(ctx, e.bucket, folder+pointer.Prefix+"/manifest.json"))
	switch {
	case err != nil:
		return outcome.Failed[Live]{Err: err}
	case !found:
		return outcome.Failed[Live]{Err: fmt.Errorf("the live version %s has no manifest.json", pointer.Version)}
	}
	manifest, err := protocol.DecodeManifest(body)
	if err != nil {
		return outcome.Failed[Live]{Err: fmt.Errorf("decode the manifest of version %s: %w", pointer.Version, err)}
	}
	classes := slices.DeleteFunc(slices.Clone(manifest.DoClasses), deploy.IsReservedClass)
	slices.Sort(classes)
	return outcome.Found[Live]{Value: Live{Script: manifest.ScriptName, Classes: classes}}
}
