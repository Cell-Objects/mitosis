package shelf

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"

	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
	"github.com/Cell-Objects/mitosis-go/go/internal/replica/layout"
	"github.com/Cell-Objects/mitosis-go/go/internal/replica/store"
)

type Head struct {
	UpTo uint64
	Sum  uint64
}

type head struct {
	UpTo uint64 `json:"up_to"`
	Sum  string `json:"sum,omitempty"`
}

func (s Shelf) headKey(folder uint64) string {
	return layout.EncodeKey(s.folder(folder) + "/head.json")
}

func (s Shelf) Head(ctx context.Context, folder uint64) outcome.Read[Head] {
	body, found, err := outcome.Get(store.Lookup(ctx, s.bucket, s.headKey(folder)))
	if err != nil || !found {
		return outcome.FromLookup(Head{}, false, err)
	}
	var file head
	var sum uint64
	if err = json.Unmarshal(body, &file); err == nil && file.Sum != "" {
		sum, err = strconv.ParseUint(file.Sum, 16, 64)
	}
	if err != nil {
		return outcome.Failed[Head]{Err: fmt.Errorf("the head of %s, folder %d, is damaged: %w", s.room, folder, err)}
	}
	return outcome.Found[Head]{Value: Head{file.UpTo, sum}}
}

func (s Shelf) PutHead(ctx context.Context, folder uint64, to Head) error {
	file := head{UpTo: to.UpTo}
	if to.Sum != 0 {
		file.Sum = fmt.Sprintf("%016x", to.Sum)
	}
	body, err := json.Marshal(file)
	if err != nil {
		return err
	}
	_, err = s.bucket.Put(ctx, s.headKey(folder), body, nil, store.Condition{})
	return err
}
