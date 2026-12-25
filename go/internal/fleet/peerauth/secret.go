package peerauth

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"

	"github.com/Cell-Objects/mitosis-go/go/internal/policy/decode"
	policyoutcome "github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
	"github.com/Cell-Objects/mitosis-go/go/internal/trace"
)

const (
	SecretKey = "fleet/peer-auth.json"

	secretVersion = 1
)

type storedSecret struct {
	Version uint8  `json:"version"`
	Key     string `json:"key"`
}

func EncodeSecret(key Key) []byte {
	data, err := json.Marshal(storedSecret{Version: secretVersion, Key: hex.EncodeToString(key[:])})
	if err != nil {
		panic(err)
	}
	return data
}

func DecodeSecret(data []byte) (Key, error) {
	var stored storedSecret
	if err := decode.Into(data, &stored, decode.Closed); err != nil {
		return Key{}, fmt.Errorf("decode fleet peer authentication secret: %w", err)
	}
	if stored.Version != secretVersion {
		return Key{}, fmt.Errorf("unsupported fleet peer authentication secret version %d", stored.Version)
	}
	var key Key
	if !decodeHex(key[:], stored.Key) {
		cause := "hexadecimal must be lowercase ASCII"
		if len(stored.Key) != 2*len(key) {
			cause = "incorrect hexadecimal length"
		}
		return Key{}, fmt.Errorf("invalid fleet peer authentication secret: %w", errors.New(cause))
	}
	return key, nil
}

type SecretStore interface {
	Get(ctx context.Context, key string) policyoutcome.Read[[]byte]
	Create(ctx context.Context, key string, body []byte) policyoutcome.Write
}

func LoadOrCreate(ctx context.Context, store SecretStore) (Key, error) {
	return loadOrCreate(ctx, store, rand.Reader)
}

func loadOrCreate(ctx context.Context, store SecretStore, random io.Reader) (Key, error) {
	if key, found, err := policyoutcome.Get(load(ctx, store)); found || err != nil {
		if trace.Fleet.On() {
			outcome := "loaded"
			if err != nil {
				outcome = "load_failed"
			}
			traceSecretStep(ctx, "fleet.peerauth.load_or_create", outcome, err)
		}
		return key, err
	}
	var key Key
	if _, err := io.ReadFull(random, key[:]); err != nil {
		if trace.Fleet.On() {
			traceSecretStep(ctx, "fleet.peerauth.load_or_create", "draw_failed", err)
		}
		return Key{}, fmt.Errorf("draw the fleet peer authentication secret: %w", err)
	}
	created, err := policyoutcome.Accepted(store.Create(ctx, SecretKey, EncodeSecret(key)))
	if err != nil {
		if trace.Fleet.On() {
			traceSecretStep(ctx, "fleet.peerauth.load_or_create", "create_failed", err)
		}
		return Key{}, fmt.Errorf("create fleet peer authentication secret: %w", err)
	}
	if created {
		if trace.Fleet.On() {
			traceSecretStep(ctx, "fleet.peerauth.load_or_create", "created", nil)
		}
		return key, nil
	}
	key, found, err := policyoutcome.Get(load(ctx, store))
	if err == nil && !found {
		err = errors.New("peer authentication secret disappeared after create race")
	}
	if trace.Fleet.On() {
		outcome := "lost_create_race_loaded"
		if err != nil {
			outcome = "lost_create_race_unreadable"
		}
		traceSecretStep(ctx, "fleet.peerauth.load_or_create", outcome, err)
	}
	return key, err
}

func LoadExisting(ctx context.Context, store SecretStore) (Key, error) {
	key, found, err := policyoutcome.Get(load(ctx, store))
	if err == nil && !found {
		err = errors.New("fleet has no peer authentication secret; start a current cellobjects node first")
	}
	if trace.Fleet.On() {
		outcome := "loaded"
		if err != nil {
			outcome = "unavailable"
		}
		traceSecretStep(ctx, "fleet.peerauth.load_existing", outcome, err)
	}
	return key, err
}

func traceSecretStep(ctx context.Context, ev, outcome string, err error) {
	trace.Fleet.Event(ctx, ev, trace.Outcome(outcome), slog.String("object", SecretKey), trace.Err(err))
}

func load(ctx context.Context, store SecretStore) policyoutcome.Read[Key] {

	body, found, err := policyoutcome.Get(store.Get(ctx, SecretKey))
	if err != nil {
		return policyoutcome.Failed[Key]{Err: fmt.Errorf("read fleet peer authentication secret: %w", err)}
	}
	if !found {
		return policyoutcome.Absent[Key]{}
	}
	key, err := DecodeSecret(body)
	return policyoutcome.FromLookup[Key](key, err == nil, err)
}
