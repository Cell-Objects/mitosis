package shelf

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
	"github.com/Cell-Objects/mitosis-go/go/internal/replica/layout"
	"github.com/Cell-Objects/mitosis-go/go/internal/replica/store"
)

func (s Shelf) markKey() string {
	return layout.EncodeKey(layout.CellPrefix(s.prefix, s.room) + "/retired.json")
}

func (s Shelf) Mark(ctx context.Context) outcome.Read[uint64] {
	body, marked, err := outcome.Get(store.Lookup(ctx, s.bucket, s.markKey()))
	if err != nil || !marked {
		return outcome.FromLookup(uint64(0), false, err)
	}
	var fields map[string]json.RawMessage
	var below *uint64
	err = json.Unmarshal(body, &fields)
	if raw, ok := fields["retired_below"]; ok && err == nil {
		err = json.Unmarshal(raw, &below)
	}
	if err == nil && below == nil {
		err = errors.New("missing field `retired_below`")
	}
	if err != nil {
		return outcome.Failed[uint64]{Err: fmt.Errorf("decode the mark of %s: %w", s.room, err)}
	}
	return outcome.Found[uint64]{Value: *below}
}

func (s Shelf) PutMark(ctx context.Context, below uint64) error {
	body, err := json.Marshal(map[string]uint64{"retired_below": below})
	if err != nil {
		return err
	}
	_, err = s.bucket.Put(ctx, s.markKey(), body, nil, store.Condition{})
	return err
}
