package leases

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"

	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/bucket"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/fleetjson"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/place"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/records"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
	"github.com/Cell-Objects/mitosis-go/go/internal/trace"
)

const returnTries = 5

var errReturnMoved = errors.New("the lease moved under every write")

func (s *Store) Return(ctx context.Context, here place.Names, addr string) (err error) {
	if here.Place.IsZero() || here.Run.IsZero() || addr == "" {
		return errors.New("a returning node names its place, its run and its address")
	}
	key := records.NodeLeaseKey(s.o.Node)
	value, err := json.Marshal(records.Returning{Place: here.Place, Run: here.Run, Addr: addr})
	if err != nil {
		return err
	}
	written := "absent"
	if trace.Fleet.On() {
		defer func() {
			trace.Fleet.Event(ctx, "fleet.lease.returning", slog.String("node", s.o.Node), slog.String("place", here.Place.String()),
				slog.String("run", here.Run.String()), slog.String("addr", addr), trace.Outcome(written), trace.Err(err))
		}()
	}
	for range returnTries {
		var stored outcome.Found[[]byte]
		switch read := s.o.SelfBucket.Lookup(ctx, key).(type) {
		case outcome.Found[[]byte]:
			stored = read
		case outcome.Absent[[]byte]:
			return nil
		case outcome.Failed[[]byte]:
			return fmt.Errorf("read %s: %w", key, read.Err)
		}
		var fields map[string]json.RawMessage
		if err := json.Unmarshal(stored.Value, &fields); err != nil {
			return fmt.Errorf("decode %s: %w", key, err)
		}
		if bytes.Equal(fields["returning"], value) {
			written = "written"
			return nil
		}
		fields["returning"] = value
		if fields["writer"], err = json.Marshal(s.o.Stamps.Next()); err != nil {
			return err
		}
		body, err := fleetjson.Marshal(fields)
		if err != nil {
			return err
		}
		switch put := s.o.SelfBucket.PutCAS(ctx, key, body, bucket.IfToken(stored.Token)).(type) {
		case outcome.Applied:
			written = "written"
			return nil
		case outcome.Rejected:
			written = "moved"
			continue
		case outcome.NotApplied:
			return fmt.Errorf("write %s: %w", key, put.Err)
		case outcome.Ambiguous:
			written = "ambiguous"
			continue
		}
	}
	return errReturnMoved
}
