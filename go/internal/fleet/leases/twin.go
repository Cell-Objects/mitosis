package leases

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
)

var ErrNameHeld = errors.New("the node lease is held by another process")

func (s *Store) AwaitOwnName(ctx context.Context, wait, poll time.Duration) error {
	deadline := time.Now().Add(wait)
	spec := core.NodeLeaseSpec{Generation: s.o.ProbePublicKey, ResumeGeneration: s.o.ResumeGeneration}
	for {
		read, lease := readLease(ctx, s.o.SelfBucket, s.o.Node)
		raw := recordOf(read)
		record, found, err := outcome.Get(s.judged(read, lease))
		now := s.o.Clock.WallMs()
		switch {
		case err == nil && (!found || !core.ForeignLiveLease(record, spec, now)):
			return nil
		case err == nil:
			s.sighted(ctx, raw, true, now)
		case ctx.Err() != nil:
			return ctx.Err()
		}
		if time.Now().After(deadline) {
			if err != nil {
				return fmt.Errorf("the node lease could not be read: %w", err)
			}
			return ErrNameHeld
		}
		timer := time.NewTimer(poll)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}
