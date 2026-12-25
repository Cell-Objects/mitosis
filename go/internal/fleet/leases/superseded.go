package leases

import (
	"context"
	"errors"

	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
)

var errSuperseded = errors.New("another start of this node runs on the same data directory (its run is listed after this " +
	"one in runs): this run renews its lease no more, and stops when it ends")

func NeverSuperseded() (bool, error) { return false, nil }

func (s *Store) superseded(ctx context.Context) bool {
	newer, err := s.o.Superseded()
	if err != nil {
		s.o.Logger.WarnContext(ctx, "the runs of this node's data directory cannot be read; the renewal goes on",
			"event", "place_runs_unreadable", logline.Error(err))
		return false
	}
	if newer {
		s.o.Logger.ErrorContext(ctx, errSuperseded.Error(), "event", "place_superseded", "node", s.o.Node)
	}
	return newer
}
