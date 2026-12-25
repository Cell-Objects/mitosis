package kvblob

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/Cell-Objects/mitosis-go/go/internal/egress/gate"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
	"github.com/Cell-Objects/mitosis-go/go/internal/services/kv"
)

type Store interface {
	Get(ctx context.Context, key string) outcome.Read[[]byte]
	Put(ctx context.Context, key string, value []byte) error
	List(ctx context.Context, prefix string) ([]string, error)
	DeleteMany(ctx context.Context, keys []string) (gone []string, err error)
}

type Request struct {
	Pass  *gate.Pass
	Cell  string
	Epoch uint64
	JSON  []byte
	Value []byte
}

type Reply struct {
	Bytes []byte
	JSON  []byte
}

func Run(ctx context.Context, store Store, r Request) (Reply, error) {
	if r.Cell == "" || r.Epoch == 0 {
		r.Pass.Drop()
		return Reply{}, errors.New("KV blob I/O requires active cell storage")
	}
	if err := r.Pass.Wait(ctx); err != nil {
		return Reply{}, err
	}
	var value any
	if err := json.Unmarshal(r.JSON, &value); err != nil {
		return Reply{}, fmt.Errorf("invalid request: %w", err)
	}
	fields, _ := value.(map[string]any)
	mode, err := text(fields, "mode")
	if err != nil {
		return Reply{}, err
	}
	switch mode {
	case "prepare":
		return prepare(fields, r)
	case "get":
		return get(ctx, store, fields, r)
	case "put":
		return put(ctx, store, fields, r)
	case "sweep":
		return sweep(ctx, store, fields, r)
	}
	return Reply{}, fmt.Errorf("unknown mode %s", mode)
}

func text(fields map[string]any, name string) (string, error) {
	s, ok := fields[name].(string)
	if !ok {
		return "", fmt.Errorf("request has no %s", name)
	}
	return s, nil
}

func reference(fields map[string]any) (kv.BlobRef, error) {
	s, err := text(fields, "reference")
	if err != nil {
		return kv.BlobRef{}, err
	}
	return kv.ParseBlobRef(s)
}

func answer(v any) (Reply, error) {
	raw, err := json.Marshal(v)
	return Reply{JSON: raw}, err
}

func prepare(fields map[string]any, r Request) (Reply, error) {
	digest, err := text(fields, "digest")
	if err != nil {
		return Reply{}, err
	}
	ref, err := kv.NewBlobRefV2(r.Epoch, digest)
	if err != nil {
		return Reply{}, err
	}
	return answer(map[string]string{"reference": ref.Encode()})
}

func get(ctx context.Context, store Store, fields map[string]any, r Request) (Reply, error) {
	ref, err := reference(fields)
	if err != nil {
		return Reply{}, err
	}
	if !ref.ReadableBy(r.Epoch) {
		return Reply{}, errors.New("a KV row references a later ownership epoch")
	}
	value, found, err := outcome.Get(store.Get(ctx, ref.ObjectKey(r.Cell)))
	if err != nil {
		return Reply{}, err
	}
	if !found {
		return answer(map[string]bool{"found": false})
	}
	if value == nil {
		value = []byte{}
	}
	return Reply{Bytes: value}, nil
}

func put(ctx context.Context, store Store, fields map[string]any, r Request) (Reply, error) {
	if r.Value == nil {
		return Reply{}, errors.New("request has no byte view")
	}
	ref, err := reference(fields)
	if err != nil {
		return Reply{}, err
	}
	if !ref.WritableBy(r.Epoch) {
		return Reply{}, errors.New("a new KV blob must use the active ownership epoch")
	}
	if len(r.Value) > kv.MaxValueBytes {
		return Reply{}, fmt.Errorf("a KV value has at most %d bytes", kv.MaxValueBytes)
	}
	if err := store.Put(ctx, ref.ObjectKey(r.Cell), r.Value); err != nil {
		return Reply{}, err
	}
	return answer(map[string]bool{"ok": true})
}

func sweep(ctx context.Context, store Store, fields map[string]any, r Request) (Reply, error) {
	list, ok := fields["live"].([]any)
	if !ok {
		return Reply{}, errors.New("request has no live blob reference list")
	}
	live := make(map[string]bool, len(list))
	for _, v := range list {
		s, ok := v.(string)
		if !ok {
			return Reply{}, errors.New("the live blob reference list contains a non-string")
		}
		ref, err := kv.ParseBlobRef(s)
		if err != nil {
			return Reply{}, err
		}
		if !ref.ReadableBy(r.Epoch) {
			return Reply{}, errors.New("the live blob reference list contains a later epoch")
		}
		live[ref.Encode()] = true
	}
	prefix := kv.BlobV2ObjectPrefix(r.Cell)
	keys, err := store.List(ctx, prefix)
	if err != nil {
		return Reply{}, err
	}
	var doomed []string
	for _, key := range keys {
		suffix, ok := strings.CutPrefix(key, prefix)
		if !ok {
			return Reply{}, errors.New("the KV blob listing returned a key outside its prefix")
		}
		ref, err := kv.ParseBlobObjectSuffix(suffix)
		if err != nil {
			return Reply{}, err
		}
		if ref.CollectableBy(r.Epoch) && !live[ref.Encode()] {
			doomed = append(doomed, key)
		}
	}
	gone := 0
	if len(doomed) > 0 {
		deleted, err := store.DeleteMany(ctx, doomed)
		if gone = len(deleted); gone != len(doomed) {
			refused := fmt.Errorf("%d blob(s) refused deletion", len(doomed)-gone)
			if err != nil {
				return Reply{}, &refusedError{refused.Error(), err}
			}
			return Reply{}, refused
		}
	}
	return answer(map[string]int{"removed": gone})
}

type refusedError struct {
	text string
	err  error
}

func (e *refusedError) Error() string { return e.text }
func (e *refusedError) Unwrap() error { return e.err }
