package leases

import (
	"context"

	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
)

func (s *Store) Release(ctx context.Context) error {
	record, found, err := outcome.Get(read(ctx, s.o.SelfBucket, s.o.Node))
	if err != nil || !found {
		return err
	}
	now := s.o.Clock.WallMs()
	if record.Generation != s.o.ProbePublicKey || record.ExpiresMs <= now {
		return nil
	}
	held := record.ExpiresMs
	record.ExpiresMs = now
	result := s.write(ctx, WriteRequest{Guard: core.CasGuardMatch{Etag: record.Etag}, Record: record, Released: true, AuthorityExpiresMs: option.Some(held)})
	s.o.Logger.InfoContext(ctx, "node lease released", "event", "node_lease_released", "node", s.o.Node,
		"outcome", outcome.WriteName(result.Write), logline.Error(outcome.WriteErr(result.Write)))
	return outcome.WriteErr(result.Write)
}
