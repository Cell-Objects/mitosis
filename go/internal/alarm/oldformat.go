package alarm

import (
	"context"
	"log/slog"

	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/bucket"
	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
)

const oldFormat = "wake/format.json"

func WarnOfOldNotes(ctx context.Context, store *bucket.Store, log *slog.Logger) {
	_, found, err := outcome.Get(store.LookupHead(ctx, oldFormat))
	switch {
	case err != nil:
		log.Warn("could not see whether the bucket has alarms of celld or rust-final, which this version does not find",
			"event", "old_alarms_unknown", logline.Error(err))
	case found:
		log.Warn("this bucket was written by celld or rust-final, and this version does not find the alarms of that time: "+
			"an object that sleeps misses its alarm until something opens it; see docs/moving-from-celld.md", "event", "old_alarms_not_found")
	}
}
