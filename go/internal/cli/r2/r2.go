package r2cmd

import (
	"context"
	_ "embed"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"os/signal"
	"slices"
	"strconv"
	"strings"
	"syscall"

	"github.com/Cell-Objects/mitosis-go/go/internal/cli/common"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/bucket"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/scope"
	"github.com/Cell-Objects/mitosis-go/go/internal/oserror"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
	"github.com/Cell-Objects/mitosis-go/go/internal/r2"
)

const (
	readChunk = 1 << 20

	currentPointer = "deploy/current.json"

	fleetCheckPrefixes = 100
)

//go:embed help.txt
var helpText string

func Run(ctx context.Context, env *common.Env, args []string) error {
	c, wantsHelp, err := parse(env, args)
	if err != nil {
		return err
	}
	if wantsHelp {
		return common.NewOutput(env, common.Text).Help(help())
	}
	storage, err := c.fleet.Resolve(env, "cellobjects r2")
	if err != nil {
		return err
	}
	store, err := env.OpenBucket(ctx, storage)
	if err != nil {
		return err
	}
	defer func() { _ = store.Close() }()
	options := r2.Options{Fleet: store, Now: env.Now}
	if c.direct {
		place, err := fleetIn(ctx, store)
		if err != nil {
			return err
		}
		if place != "" {
			return fmt.Errorf("--bucket holds a cellobjects fleet (at %s): cellobjects r2 --direct never "+
				"reads or writes a fleet bucket", common.DebugString(place))
		}
		options = r2.Options{Direct: store, Now: env.Now}
		c.place = common.Place(store, scope.App{})
	} else {
		if err := common.CheckApp(ctx, store, storage.App); err != nil {
			return err
		}
		c.stored = r2.TenantBucket(storage.App.String(), c.bucket)
		c.place = common.Place(store, storage.App) + "r2/" + c.bucket + "/"
		if c.verb == "put" || c.verb == "delete" {
			env.NoteOwn(ctx, store, storage.App)
		}
	}
	objects := r2.New(options)
	switch c.verb {
	case "get":
		return c.get(ctx, env, objects)
	case "head":
		return c.head(ctx, env, objects)
	case "put":
		return c.put(ctx, env, objects)
	case "delete":
		if err := objects.Delete(ctx, c.stored, c.keys); err != nil {
			return err
		}
		env.Note("deleted %d object(s) from %s", len(c.keys), c.place)
		return nil
	default:
		return c.list(ctx, env, objects)
	}
}

func (c *command) format() common.Format {
	if c.json {
		return common.JSON
	}
	return common.Text
}

func (c *command) noObject() error {
	return fmt.Errorf("no object %s in r2 bucket %s", common.DebugString(c.keys[0]), common.DebugString(c.bucket))
}

func (c *command) get(ctx context.Context, env *common.Env, objects *r2.Store) error {
	read, found, err := outcome.Get(objects.Get(ctx, c.stored, c.keys[0], r2.GetRequest{}))
	if err != nil {
		return err
	}
	if !found {
		return c.noObject()
	}
	defer func() { _ = read.Body.Close() }()
	return common.NewOutput(env, common.Text).Stream(read.Body, read.Object.Size)
}

func (c *command) head(ctx context.Context, env *common.Env, objects *r2.Store) error {
	object, found, err := outcome.Get(objects.Head(ctx, c.stored, c.keys[0]))
	if err != nil {
		return err
	}
	if !found {
		return c.noObject()
	}
	out := common.NewOutput(env, c.format())
	if err := out.Row(record{object}); err != nil {
		return err
	}
	return out.Finish()
}

var errInterrupted = errors.New("interrupted: nothing was written")

func (c *command) put(ctx context.Context, env *common.Env, objects *r2.Store) error {
	ctx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()
	put, err := objects.OpenPut(ctx, c.stored, c.keys[0], r2.PutRequest{HTTP: c.http, Custom: c.custom})
	if err != nil {
		return err
	}
	defer put.Abort(ctx)
	body := env.Stdin
	if c.path != nil {
		file, err := os.Open(*c.path)
		if err != nil {
			return fmt.Errorf("open %s: %w", *c.path, oserror.Rust(err))
		}
		defer func() { _ = file.Close() }()
		body = file
	}
	chunk, next := readAhead(ctx, body)
	for {
		select {
		case <-ctx.Done():
			return errInterrupted
		case read := <-chunk:
			if err := put.Push(ctx, read.data); err != nil {
				return interrupted(ctx, err)
			}
			if outcome.Ended(read.err) {
				answer, err := put.Finish(ctx)
				if err != nil {
					return interrupted(ctx, err)
				}
				env.Note("wrote %s (%d bytes) to %s", common.DebugString(c.keys[0]), answer.Object.Size, c.place)
				return nil
			}
			if read.err != nil {
				return fmt.Errorf("read the object body: %w", oserror.Rust(read.err))
			}
			next <- struct{}{}
		}
	}
}

func interrupted(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		return errInterrupted
	}
	return err
}

type piece struct {
	data []byte
	err  error
}

func readAhead(ctx context.Context, body io.Reader) (<-chan piece, chan<- struct{}) {
	pieces, next := make(chan piece), make(chan struct{}, 1)
	go func() {
		buffer := make([]byte, readChunk)
		for {
			n, err := body.Read(buffer)
			select {
			case pieces <- piece{buffer[:n], err}:
			case <-ctx.Done():
				return
			}
			select {
			case <-next:
			case <-ctx.Done():
				return
			}
		}
	}()
	return pieces, next
}

func (c *command) list(ctx context.Context, env *common.Env, objects *r2.Store) error {
	out := common.NewOutput(env, c.format())
	defer func() { _ = out.Finish() }()
	listed, err := common.List(ctx, out, c.bounds,
		func(ctx context.Context, limit int, after common.Resume) (common.Page[row], error) {
			cursor := ""
			if after.Token != nil {
				cursor = *after.Token
			}
			startAfter, _ := after.Boundary()
			page, err := objects.List(ctx, c.stored, r2.ListRequest{
				Prefix: c.prefix, Cursor: cursor, StartAfter: startAfter, Limit: int64(limit),
			})
			if err != nil {
				return common.Page[row]{}, err
			}
			rows := make([]row, len(page.Objects))
			for i, object := range page.Objects {
				rows[i] = row{object}
			}
			return common.Page[row]{Rows: rows, Next: page.Cursor}, nil
		})
	if err != nil {
		return err
	}
	if err := out.Finish(); err != nil {
		return err
	}
	listed.Report(env, "object", "--after")
	return nil
}

type row struct{ object r2.Object }

func (r row) Lines() []string { return []string{r.object.Key} }
func (r row) Cursor() string  { return r.object.Key }
func (r row) JSON() any {
	return map[string]any{
		"key": r.object.Key, "size": r.object.Size, "etag": etag(r.object), "uploaded": r.object.UploadedMs,
	}
}

func etag(object r2.Object) any {
	if object.ETag == "" {
		return nil
	}
	return object.ETag
}

type record struct{ object r2.Object }

func (r record) JSON() any { return r.object }

func (r record) Lines() []string {
	tag := r.object.ETag
	if tag == "" {
		tag = "-"
	}
	lines := []string{
		"key:      " + r.object.Key,
		"size:     " + strconv.FormatUint(r.object.Size, 10),
		"etag:     " + tag,
		"uploaded: " + strconv.FormatInt(r.object.UploadedMs, 10),
	}
	for _, field := range r.object.HTTP.Fields() {
		lines = append(lines, "http."+field.Name+": "+field.Value)
	}
	for _, name := range slices.Sorted(maps.Keys(r.object.Custom)) {
		lines = append(lines, "custom."+name+": "+r.object.Custom[name])
	}
	return lines
}

func fleetIn(ctx context.Context, store *bucket.Store) (string, error) {
	exists := func(key string) (bool, error) {
		_, found, err := outcome.Get(store.Lookup(ctx, key))
		return found, err
	}
	if found, err := exists(currentPointer); found || err != nil {
		return currentPointer, err
	}
	prefixes, err := store.CommonPrefixes(ctx, "")
	if err != nil {
		return "", err
	}
	if len(prefixes) > fleetCheckPrefixes {
		return "", fmt.Errorf("--bucket has %d first-level prefixes; cellobjects r2 --direct looks under each "+
			"(at most %d) for a cellobjects fleet and cannot check them all", len(prefixes), fleetCheckPrefixes)
	}
	for _, prefix := range prefixes {
		if prefix == "deploy" {
			return "deploy/", nil
		}
		pointer := prefix + "/" + currentPointer
		if found, err := exists(pointer); found || err != nil {
			return pointer, err
		}
	}
	return "", nil
}

func help() string {
	var flags strings.Builder
	line := func(flag, text string) { fmt.Fprintf(&flags, "  %-27s %s\n", flag, text) }
	line("--path FILE", "read the body from a file")
	line("--pipe", "read the body from standard input")
	line("--metadata JSON", "customMetadata, as a JSON object of strings")
	for _, f := range httpFlags {
		line(f.flag+" VALUE", "set httpMetadata."+f.field)
	}
	line("--cache-expiry MS", "set httpMetadata.cacheExpiry, in unix milliseconds")
	return strings.NewReplacer("{flags}\n", flags.String(), "{listing}", common.ListingHelp,
		"{fleet}", common.FleetHelp).Replace(helpText)
}
