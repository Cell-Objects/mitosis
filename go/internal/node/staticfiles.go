package node

import (
	"context"
	"errors"
	"maps"
	"slices"

	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/protocol"
	"github.com/Cell-Objects/mitosis-go/go/internal/ingress/assets"
	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
)

const standIn = "export default { fetch() { return new Response('Not found', { status: 404 }); } };"

type unreadError struct{ err error }

func (e *unreadError) Error() string { return e.err.Error() }
func (e *unreadError) Unwrap() error { return e.err }

func temporary(err error) bool {
	var unread *unreadError
	var files *assets.TemporaryError
	return errors.As(err, &unread) || errors.As(err, &files)
}

func warm(ctx context.Context, slot *appSlot, d *deployment) error {
	for _, s := range d.scripts {
		if s.index == nil {
			continue
		}
		resolver, err := assets.New(s.index, slot.files, s.assetOnly)
		if err != nil {
			return err
		}
		if err := slot.files.Warm(ctx, s.index); err != nil {
			return err
		}
		s.assets = resolver
	}
	return nil
}

func filesOf(scripts []*script) []*assets.Resolver {
	var files []*assets.Resolver
	for _, s := range scripts {
		if s.assets != nil {
			files = append(files, s.assets)
		}
	}
	return files
}

func (g *generation) files() []*assets.Resolver {
	return filesOf(slices.Collect(maps.Values(g.scripts)))
}

func (n *Node) sweep(slot *appSlot, installed *deployment) {
	inUse := slices.Concat(filesOf(installed.scripts), slot.before)
	for _, g := range slot.surface.running() {
		inUse = append(inUse, g.files()...)
	}
	kept := make([]*protocol.AssetIndex, 0, len(inUse))
	for _, files := range inUse {
		kept = append(kept, files.Index())
	}
	if err := slot.files.Sweep(kept...); err != nil {
		slot.log.Warn("old static files could not be deleted", "event", "static_files_sweep_failed", logline.Error(err))
	}
}
