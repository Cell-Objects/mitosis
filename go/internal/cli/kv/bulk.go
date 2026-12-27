package kvcmd

import (
	"bufio"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"syscall"

	"github.com/Cell-Objects/mitosis-go/go/internal/cli/common"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/fleetjson"
	"github.com/Cell-Objects/mitosis-go/go/internal/oserror"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
	"github.com/Cell-Objects/mitosis-go/go/internal/services/kv"
)

func bulkPut(ctx context.Context, env *common.Env, n namespace, path string) error {
	var entries []json.RawMessage
	if err := readArray(path, "a Wrangler bulk file", &entries); err != nil {
		return err
	}
	for _, text := range entries {
		entry, err := decode(text)
		if err != nil {
			return err
		}
		name, request, err := importRequest(entry)
		if err != nil {
			return err
		}
		if _, _, err := n.call(ctx, request); err != nil {
			return fmt.Errorf("write %s: %w", common.DebugString(name), err)
		}
	}
	env.Note("wrote %d key(s) to %s", len(entries), n.place)
	return nil
}

func importRequest(entry any) (name string, request map[string]any, err error) {
	name, ok := member(entry, "key").(string)
	if !ok {
		text, err := fleetjson.Marshal(entry)
		if err != nil {
			return "", nil, err
		}
		return "", nil, fmt.Errorf("a bulk entry has no `key`: %s", text)
	}
	raw, ok := member(entry, "value").(string)
	if !ok {
		return "", nil, fmt.Errorf("bulk entry %s has no `value`", common.DebugString(name))
	}
	value := []byte(raw)
	if member(entry, "base64") == true {
		if value, ok = decodeBase64(raw); !ok {
			return "", nil, fmt.Errorf("bulk entry %s has invalid base64", common.DebugString(name))
		}
	}
	metadata := member(entry, "metadata")
	if metadata != nil {
		text, err := fleetjson.Marshal(metadata)
		if err != nil {
			return "", nil, err
		}
		metadata = string(text)
	}
	return name, putRequest(name, value, metadata, member(entry, "expiration"), member(entry, "expiration_ttl")), nil
}

func bulkDelete(ctx context.Context, env *common.Env, n namespace, path string) error {
	var names []*string
	if err := readArray(path, "a key list", &names); err != nil {
		return err
	}
	keys := make([]string, len(names))
	for i, name := range names {
		if name == nil {
			return fmt.Errorf("parse %s as a key list: %w", path, errors.New("null is not a key name"))
		}
		keys[i] = *name
	}
	for chunk := range slices.Chunk(keys, kv.MaxBulkKeys) {
		if err := n.remove(ctx, chunk); err != nil {
			return err
		}
	}
	env.Note("deleted %d key(s) from %s", len(keys), n.place)
	return nil
}

func readArray[T any](path, what string, into *[]T) error {
	data, err := readFile(path)
	if err != nil {
		return err
	}
	if err := decodeInto(data, into); err != nil {
		return fmt.Errorf("parse %s as %s: %w", path, what, err)
	}
	if *into == nil {
		return fmt.Errorf("parse %s as %s: %w", path, what, errors.New("null is not an array"))
	}
	return nil
}

func bulkGet(ctx context.Context, env *common.Env, n namespace, file *string) error {
	if file != nil {
		return exportFile(ctx, n, *file)
	}
	err := export(ctx, n, env.Stdout)
	var write *writeError
	if errors.As(err, &write) && (errors.Is(write, syscall.EPIPE) || errors.Is(write, io.ErrClosedPipe)) {
		return nil
	}
	return err
}

func exportFile(ctx context.Context, n namespace, path string) (err error) {
	temporary, err := os.CreateTemp(filepath.Dir(path), ".cellobjects-kv-export-*")
	if err != nil {
		return fmt.Errorf("create a temporary export beside %s: %w", path, oserror.Rust(err))
	}
	defer func() {
		if err != nil {
			_ = temporary.Close()
			_ = os.Remove(temporary.Name())
		}
	}()
	if err := export(ctx, n, temporary); err != nil {
		return err
	}
	if err := temporary.Close(); err != nil {
		return &writeError{err}
	}
	if err := os.Rename(temporary.Name(), path); err != nil {
		return fmt.Errorf("install the complete export at %s: %w", path, oserror.Rust(err))
	}
	return nil
}

func export(ctx context.Context, n namespace, to io.Writer) error {
	out := bufio.NewWriter(to)
	defer func() { _ = out.Flush() }()
	write := func(text ...string) error {
		for _, part := range text {
			if _, err := out.WriteString(part); err != nil {
				return &writeError{err}
			}
		}
		return nil
	}
	if err := write("[\n"); err != nil {
		return err
	}
	after, separator := "", ""
	for complete := false; !complete; {
		var entries []any
		var err error
		entries, complete, err = n.page(ctx, "", kv.MaxListLimit, after)
		if err != nil {
			return err
		}
		for _, entry := range entries {
			if after, err = keyName(entry); err != nil {
				return err
			}
			row, found, err := outcome.Get(exportRow(ctx, n, after))
			if err != nil {
				return err
			}
			if !found {
				continue
			}
			if err := write(separator, row); err != nil {
				return err
			}
			if err := out.Flush(); err != nil {
				return &writeError{err}
			}
			separator = ",\n"
		}
	}
	if err := write("\n]\n"); err != nil {
		return err
	}
	if err := out.Flush(); err != nil {
		return &writeError{err}
	}
	return nil
}

func exportRow(ctx context.Context, n namespace, name string) outcome.Read[string] {
	reply, raw, err := n.call(ctx, map[string]any{"op": "get", "key": name})
	if err != nil {
		return outcome.FromLookup[string]("", false, err)
	}
	value, found, err := outcome.Get(readKey(reply, raw))
	if err != nil || !found {
		return outcome.FromLookup[string]("", false, err)
	}
	entry := map[string]any{"key": name, "value": base64.StdEncoding.EncodeToString(value), "base64": true}
	if text, ok := member(reply, "metadata").(string); ok {
		entry["metadata"] = parsedMetadata(text)
	}
	if expiration := expirationSeconds(reply); expiration != nil {
		entry["expiration"] = expiration
	}
	encoded, err := fleetjson.Marshal(entry)
	if err != nil {
		return outcome.Failed[string]{Err: fmt.Errorf("encode an export row: %w", err)}
	}
	return outcome.Found[string]{Value: string(encoded)}
}

type writeError struct{ cause error }

func (e *writeError) Error() string { return "write the export: " + oserror.Rust(e.cause).Error() }
func (e *writeError) Unwrap() error { return e.cause }
