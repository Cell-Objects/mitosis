package node

import (
	"context"
	"errors"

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
	if d.index == nil {
		return nil
	}
	resolver, err := assets.New(d.index, slot.files, d.assetOnly)
	if err != nil {
		return err
	}
	if err := slot.files.Warm(ctx, d.index); err != nil {
		return err
	}
	d.assets = resolver
	return nil
}

func (n *Node) sweep(slot *appSlot, installed *deployment) {
	var kept []*protocol.AssetIndex
	keep := func(r *assets.Resolver) {
		if r != nil {
			kept = append(kept, r.Index())
		}
	}
	keep(installed.assets)
	keep(slot.before)
	for _, g := range slot.surface.running() {
		keep(g.assets)
	}
	if err := slot.files.Sweep(kept...); err != nil {
		n.log.Warn("old static files could not be deleted", "event", "static_files_sweep_failed", "app", slot.id, logline.Error(err))
	}
}
