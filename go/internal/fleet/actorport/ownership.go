package actorport

import (
	"context"
	"errors"
	"fmt"

	"github.com/Cell-Objects/mitosis-go/go/internal/actor"
	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/leases"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/leases/capacity"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
)

type Owners interface {
	Read(ctx context.Context, cell string) outcome.Read[core.OwnerRecord]
	ReadForClaim(ctx context.Context, cell string) outcome.Read[core.OwnerRecord]
	Claim(ctx context.Context, cell string, guard core.CasGuard, epoch uint64) outcome.Write
	Release(ctx context.Context, cell string, epoch uint64) outcome.Write
}

type PeerLeases interface {
	Read(ctx context.Context, node string) outcome.Read[core.NodeLeaseRecord]
}

type Capacity interface {
	Peers(ctx context.Context) ([]core.CapacityPeer, error)
	Shared(ctx context.Context) (capacity.View, error)
}

type Ownership struct {
	Owners   Owners     `required:"the owner records"`
	Leases   PeerLeases `required:"says whether another node is alive"`
	Capacity Capacity   `required:"says which nodes have room"`
}

var _ actor.Ownership = Ownership{}

var ErrUndecided = errors.New("the conditional write was not decided")

func (o Ownership) ReadOwner(ctx context.Context, cell string) outcome.Read[core.OwnerRecord] {
	return o.Owners.Read(ctx, cell)
}

func (o Ownership) ReadOwnerForClaim(ctx context.Context, cell string) outcome.Read[core.OwnerRecord] {
	return o.Owners.ReadForClaim(ctx, cell)
}

func (o Ownership) ReadNodeLease(ctx context.Context, node string) outcome.Read[core.NodeLeaseRecord] {
	result := o.Leases.Read(ctx, node)
	_, _, err := outcome.Get(result)
	if errors.Is(err, leases.ErrUnknownLogState) {
		return outcome.Failed[core.NodeLeaseRecord]{Err: fmt.Errorf("%w: %w", actor.ErrReported, err)}
	}
	return result
}

func (o Ownership) CasOwner(ctx context.Context, cell string, guard core.CasGuard, epoch uint64) (core.CasOutcome, error) {
	return decided(o.Owners.Claim(ctx, cell, guard, epoch))
}

func (o Ownership) ReleaseOwner(ctx context.Context, cell string, epoch uint64) (core.CasOutcome, error) {
	return decided(o.Owners.Release(ctx, cell, epoch))
}

func decided(result outcome.Write) (core.CasOutcome, error) {
	switch did := result.(type) {
	case outcome.Applied:
		return core.CasOutcomeApplied, nil
	case outcome.Rejected:
		return core.CasOutcomeRejected, nil
	case outcome.NotApplied:
		return 0, orUndecided(did.Err)
	case outcome.Ambiguous:
		return 0, orUndecided(did.Err)
	}
	return 0, ErrUndecided
}

func orUndecided(err error) error {
	if err == nil {
		return ErrUndecided
	}
	return err
}

func (o Ownership) CapacityPeers(ctx context.Context) ([]core.CapacityPeer, error) {
	return o.Capacity.Peers(ctx)
}

func (o Ownership) CapacityView(ctx context.Context) (uint64, []core.CapacityPeer, error) {
	view, err := o.Capacity.Shared(ctx)
	return view.TakenMs, view.Peers, err
}
