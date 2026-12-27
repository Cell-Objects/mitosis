package kvcmd

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/cli/common"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/operator"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/scope"
	"github.com/Cell-Objects/mitosis-go/go/internal/oserror"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
	"github.com/Cell-Objects/mitosis-go/go/internal/services/kv"
)

const timeout = 60 * time.Second

func Run(ctx context.Context, env *common.Env, args []string) error {
	c, wantsHelp, err := parse(args)
	if err != nil {
		return err
	}
	if wantsHelp {
		_ = common.NewOutput(env, common.Text).Help(help)
		return nil
	}
	var shard uint32
	if len(c.keys) > 0 {
		shard = kv.ShardOf(c.keys[0], kv.Shards)
	}
	storage, err := c.fleet.Resolve(env, "cellobjects kv")
	if err != nil {
		return err
	}
	storage.UnsafePublicAdvertise = c.unsafePublic
	subject := operator.Subject{Noun: "namespace", Source: "kv", Timeout: timeout,
		Writes: c.verb == verbPut || c.verb == verbDelete || c.verb == verbBulkPut || c.verb == verbBulkDelete}
	reachable, err := env.OpenOperator(ctx, storage, subject, storage.App.KVCell(c.namespace, shard), nil)
	if err != nil {
		return err
	}
	defer reachable.Close()
	place := "namespace " + common.DebugString(c.namespace)
	if storage.App != (scope.App{}) {
		place += " of " + storage.App.String()
	}
	n := namespace{reachable, place + " in " + storage.Bucket}

	switch c.verb {
	case verbGet:
		return get(ctx, env, n, c)
	case verbPut:
		return put(ctx, env, n, c)
	case verbDelete:
		if err := n.remove(ctx, c.keys); err != nil {
			return err
		}
		env.Note("deleted %d key(s) from %s", len(c.keys), n.place)
		return nil
	case verbList:
		return list(ctx, env, n, c)
	case verbInfo:
		return info(ctx, env, n, c)
	case verbBulkGet:
		return bulkGet(ctx, env, n, c.file)
	case verbBulkPut:
		return bulkPut(ctx, env, n, text(c.file))
	case verbBulkDelete:
		return bulkDelete(ctx, env, n, text(c.file))
	}
	return fmt.Errorf("unknown verb %s", c.verb)
}

type namespace struct {
	reachable *operator.Reachable
	place     string
}

func (n namespace) call(ctx context.Context, request map[string]any) (reply any, raw json.RawMessage, err error) {
	raw, err = n.reachable.Call(ctx, request)
	if err != nil {
		return nil, nil, err
	}
	reply, err = decode(raw)
	return reply, raw, err
}

func (n namespace) remove(ctx context.Context, keys []string) error {
	_, _, err := n.call(ctx, map[string]any{"op": "delete", "keys": keys})
	return err
}

func (n namespace) page(ctx context.Context, prefix string, limit int, after string) (keys []any, complete bool, err error) {
	reply, raw, err := n.call(ctx, map[string]any{"op": "list", "prefix": prefix, "limit": limit, "after": after})
	if err != nil {
		return nil, false, err
	}
	keys, ok := member(reply, "keys").([]any)
	if !ok {
		return nil, false, fmt.Errorf("the namespace reply carried no keys: %s", raw)
	}
	if complete = member(reply, "complete") == true; complete {
		return keys, true, nil
	}
	if len(keys) == 0 {
		return nil, false, errors.New("the namespace answered an empty page that is not its last; nothing can be listed past it")
	}
	if _, err := keyName(keys[len(keys)-1]); err != nil {
		return nil, false, err
	}
	return keys, false, nil
}

func get(ctx context.Context, env *common.Env, n namespace, c command) error {
	reply, raw, err := n.call(ctx, map[string]any{"op": "get", "key": c.keys[0]})
	if err != nil {
		return err
	}
	value, found, err := outcome.Get(readKey(reply, raw))
	if err != nil {
		return err
	}
	if !found {
		return fmt.Errorf("no key %s in namespace %s", common.DebugString(c.keys[0]), common.DebugString(c.namespace))
	}
	return common.NewOutput(env, common.Text).Bytes(value)
}

func put(ctx context.Context, env *common.Env, n namespace, c command) error {
	value := []byte(text(c.value))
	if c.file != nil {
		var err error
		if value, err = readFile(*c.file); err != nil {
			return err
		}
	}
	_, _, err := n.call(ctx, putRequest(c.keys[0], value,
		c.metadata, c.expiration, c.expirationTTL))
	if err != nil {
		return err
	}
	env.Note("wrote %s (%d bytes) to %s", common.DebugString(c.keys[0]), len(value), n.place)
	return nil
}

func list(ctx context.Context, env *common.Env, n namespace, c command) error {
	out := common.NewOutput(env, format(c.json))
	defer func() { _ = out.Finish() }()
	listed, err := common.List(ctx, out, c.bounds, func(ctx context.Context, limit int, resume common.Resume) (common.Page[key], error) {
		after := text(resume.After)
		if resume.Token != nil {
			after = *resume.Token
		}
		entries, complete, err := n.page(ctx, c.prefix, min(limit, kv.MaxListLimit), after)
		if err != nil {
			return common.Page[key]{}, err
		}
		page := common.Page[key]{Rows: make([]key, len(entries)), Next: nil}
		for i, entry := range entries {
			name, _ := member(entry, "name").(string)
			page.Rows[i] = key{name: name, expiration: expirationSeconds(entry), metadata: member(entry, "metadata")}
		}
		if !complete && len(entries) > 0 {
			page.Next = new(page.Rows[len(entries)-1].name)
		}
		return page, nil
	})
	if err != nil {
		return err
	}
	if err := out.Finish(); err != nil {
		return err
	}
	listed.Report(env, "key", "--after")
	return nil
}

type key struct {
	name       string
	expiration any
	metadata   any
}

func (k key) Lines() []string { return []string{k.name} }
func (k key) Cursor() string  { return k.name }
func (k key) JSON() any {
	return map[string]any{"name": k.name, "expiration": k.expiration, "metadata": parsedMetadata(k.metadata)}
}

func info(ctx context.Context, env *common.Env, n namespace, c command) error {
	reply, _, err := n.call(ctx, map[string]any{"op": "info"})
	if err != nil {
		return err
	}
	count := func(name string) int64 {
		if value, ok := integer(member(reply, name)); ok {
			return value
		}
		return -1
	}
	out := common.NewOutput(env, format(c.json))
	if err := out.Row(totals{live: count("live"), bytes: count("bytes"), stored: count("stored")}); err != nil {
		return err
	}
	return out.Finish()
}

type totals struct{ live, bytes, stored int64 }

func (t totals) Lines() []string {
	return []string{fmt.Sprintf("keys:    %d", t.live), fmt.Sprintf("bytes:   %d", t.bytes), fmt.Sprintf("stored:  %d", t.stored)}
}

func (t totals) JSON() any {
	return map[string]any{"keys": t.live, "bytes": t.bytes, "stored": t.stored}
}

func format(json bool) common.Format {
	if json {
		return common.JSON
	}
	return common.Text
}

func readFile(path string) ([]byte, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", path, oserror.Rust(err))
	}
	return data, nil
}
