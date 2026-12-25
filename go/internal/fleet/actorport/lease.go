package actorport

import (
	"context"

	"github.com/Cell-Objects/mitosis-go/go/internal/actor"
	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/leases"
)

type LeaseAttempts interface {
	ReadSelf(ctx context.Context, authorityExpiresMs option.Opt[uint64]) leases.SelfRead
	Write(ctx context.Context, request leases.WriteRequest) leases.WriteResult
}

type NodeLease struct {
	Store  LeaseAttempts `required:"reads and writes this node's lease"`
	MonoMs func() uint64 `required:"times how long the lease is still this node's"`
}

var _ actor.NodeLease = NodeLease{}

func (l NodeLease) ReadSelf(ctx context.Context, op core.OpId, authorityExpiresMs option.Opt[uint64]) core.EventSelfNodeLeaseRead {
	return l.Store.ReadSelf(ctx, authorityExpiresMs).Event(op)
}

func (l NodeLease) Write(ctx context.Context, op core.OpId, guard core.CasGuard, record core.NodeLeaseRecord, authorityExpiresMs option.Opt[uint64]) core.EventNodeLeaseCasCompleted {
	result := l.Store.Write(ctx, leases.WriteRequest{Guard: guard, Record: record, AuthorityExpiresMs: authorityExpiresMs})
	return result.Event(op, l.MonoMs())
}
