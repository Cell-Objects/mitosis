package node

import (
	"context"
	"errors"

	"github.com/Cell-Objects/mitosis-go/go/internal/actor"
	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	fleetport "github.com/Cell-Objects/mitosis-go/go/internal/fleet/actorport"
)

type dedicatedReplicas struct{ *appSlots }

func (p dedicatedReplicas) owner(cell string) (*replicated, error) {
	s, e := p.forCell(cell)
	if e != nil {
		return nil, e
	}
	return s.replica, nil
}
func (p dedicatedReplicas) Restore(ctx context.Context, cell string, spec core.RestoreSpec) (core.RestoreOutcome, error) {
	app, e := p.forCell(cell)
	if e != nil {
		return core.RestoreOutcome{}, e
	}
	if app.idle != 0 {
		app.admission.RLock()
		defer app.admission.RUnlock()
		app.touch()
		if err := p.ensure(ctx, app); err != nil {
			return core.RestoreOutcome{}, err
		}
	}
	r := app.replica
	return (replicaPort{r.port, r.attached, r}).Restore(ctx, cell, spec)
}
func (p dedicatedReplicas) LocalCells(ctx context.Context) ([]core.LocalCell, error) {
	var cells []core.LocalCell
	for _, s := range p.engines {
		if s.process.Cold() {
			continue
		}
		r := s.replica
		list, e := r.port.LocalCells(ctx)
		if e != nil {
			return nil, e
		}
		cells = append(cells, list...)
	}
	return cells, nil
}
func (p dedicatedReplicas) EnsureDurable(ctx context.Context, cell string, epoch uint64, revocable bool) error {
	r, e := p.owner(cell)
	if e != nil {
		return e
	}
	return r.port.EnsureDurable(ctx, cell, epoch, revocable)
}
func (p dedicatedReplicas) AwaitDurable(ctx context.Context, cell string, epoch, pos uint64) (uint64, core.ProofSource, error) {
	r, e := p.owner(cell)
	if e != nil {
		return 0, 0, e
	}
	return r.port.AwaitDurable(ctx, cell, epoch, pos)
}
func (p dedicatedReplicas) Close(ctx context.Context, req actor.CloseRequest) error {
	r, e := p.owner(req.Cell)
	if e != nil {
		return e
	}
	return r.port.Close(ctx, req)
}
func (p dedicatedReplicas) LostItsProof(cell string, epoch uint64) bool {
	r, e := p.owner(cell)
	return e != nil || r.port.LostItsProof(cell, epoch)
}

type dedicatedCoverage struct{ dedicatedReplicas }

func (p dedicatedCoverage) every(f func(fleetport.LogCoverage) bool) bool {
	for _, s := range p.engines {
		if r := s.replica.replicator(); r != nil && !f(r) {
			return false
		}
	}
	return true
}
func (p dedicatedCoverage) AllFragmentRowsTiered() bool {
	return p.every(fleetport.LogCoverage.AllFragmentRowsTiered)
}
func (p dedicatedCoverage) AllShippedTiered() bool {
	return p.every(fleetport.LogCoverage.AllShippedTiered)
}
func (p dedicatedCoverage) AllTailsTiered() bool {
	return p.every(fleetport.LogCoverage.AllTailsTiered)
}
func (p dedicatedCoverage) target(cell string) fleetport.Coverage {
	return fleetport.Coverage{Current: func() fleetport.LogCoverage {
		r, e := p.owner(cell)
		if e == nil {
			if current := r.replicator(); current != nil {
				return current
			}
		}
		return nil
	}}
}
func (p dedicatedCoverage) CoveredTxid(ctx context.Context, cell string, epoch, needed uint64) uint64 {
	p.started(ctx, cell)
	return p.target(cell).CoveredTxid(ctx, cell, epoch, needed)
}
func (p dedicatedCoverage) UploadRawL0(ctx context.Context, cell string, epoch, min, max uint64, data []byte) error {
	p.started(ctx, cell)
	return p.target(cell).UploadRawL0(ctx, cell, epoch, min, max, data)
}
func (p dedicatedCoverage) ChainEnd(ctx context.Context, cell string, epoch uint64) (uint64, error) {
	p.started(ctx, cell)
	return p.target(cell).ChainEnd(ctx, cell, epoch)
}

func (p dedicatedCoverage) started(ctx context.Context, cell string) {
	app, err := p.forCell(cell)
	if err != nil || app.replica.replicator() != nil || p.ensure == nil {
		return
	}
	if app.idle != 0 {
		app.admission.RLock()
		defer app.admission.RUnlock()
		app.touch()
	}
	_ = p.ensure(ctx, app)
}

type logSlots []slotReplicator

func (slots logSlots) Register() (func(), error) {
	var undo []func()
	release := func() {
		for _, f := range undo {
			f()
		}
	}
	for _, s := range slots {
		f, err := s.Register()
		if err != nil {
			release()
			return nil, err
		}
		undo = append(undo, f)
	}
	return release, nil
}
func (slots logSlots) RequestStop() {
	for _, s := range slots {
		s.RequestStop()
	}
}
func (slots logSlots) Abandon() {
	for _, s := range slots {
		s.Abandon()
	}
}
func (slots logSlots) Close(ctx context.Context) error {
	var err error
	for _, s := range slots {
		err = errors.Join(err, s.Close(ctx))
	}
	return err
}
