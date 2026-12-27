package cellcmd

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"

	"github.com/Cell-Objects/mitosis-go/go/internal/cli/common"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/coretypes"
	"github.com/Cell-Objects/mitosis-go/go/internal/deploy"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/bucket"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/scope"
	"github.com/Cell-Objects/mitosis-go/go/internal/history/shelf"
	"github.com/Cell-Objects/mitosis-go/go/internal/history/tidy"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/cellscope"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
	"github.com/Cell-Objects/mitosis-go/go/internal/replica/bucketstore"
	"github.com/Cell-Objects/mitosis-go/go/internal/replica/ltxerr"
	"github.com/Cell-Objects/mitosis-go/go/internal/replica/store"
)

func Run(ctx context.Context, env *common.Env, args []string) error {
	if err := keepPrivate(); err != nil {
		return fmt.Errorf("keep the environment from other processes of this user: %w", err)
	}
	if len(args) == 0 {
		return common.NewOutput(env, common.Text).Help(listHelp)
	}
	switch args[0] {
	case "list":
		return runList(ctx, env, args[1:])
	case "show":
		return runShow(ctx, env, args[1:])
	case "classes":
		return runClasses(ctx, env, args[1:])
	case "gc":
		return runGC(ctx, env, args[1:])
	case "fsck":
		return runFsck(ctx, env, args[1:])
	case "-h", "--help", "help":
		return common.NewOutput(env, common.Text).Help(listHelp)
	}
	return common.Usagef("unknown cell command: %s; use cellobjects cell list, show, classes, gc or fsck", args[0])
}

type cell struct {
	scope  string
	shared bool
	app    string
}

func (c cell) Lines() []string {
	if c.app == "" {
		return []string{c.scope}
	}
	return []string{c.scope + "  (" + c.app + ")"}
}
func (c cell) Cursor() string { return c.scope }

func (c cell) JSON() any {
	row := map[string]any{"scope": c.scope, "class": nil, "id": c.scope, "reserved": false}
	if class, id, ok := strings.Cut(c.scope, ":"); ok {
		row["class"], row["id"], row["reserved"] = class, id, deploy.IsReservedClass(class)
	}
	if c.shared {
		row["app"] = c.app
	}
	return row
}

func cellPage(ctx context.Context, store *bucket.Store, options listOptions, limit int, resume common.Resume) (scopes []string, next *string, err error) {
	startAfter := ""
	boundary, bounded := resume.Boundary()
	if bounded {
		startAfter = "cells/" + boundary
	}
	continuation := ""
	if resume.Token != nil {
		continuation = *resume.Token
	}
	children, token, err := store.CommonPrefixesPage(ctx, options.prefix(), startAfter, continuation, limit)
	if err != nil {
		return nil, next, fmt.Errorf("enumerate Durable Object instances: %w", err)
	}
	if token != "" {
		next = &token
	}
	var after *string
	if bounded {
		after = &boundary
	}
	scopes = cellScopes(children, options.class, after)
	if app := options.fleet.App; app != (scope.App{}) {
		scopes = slices.DeleteFunc(scopes, func(cell string) bool { return !app.Owns(cell) })
	}
	return scopes, next, nil
}

func cellScopes(children []string, class, after *string) []string {
	var scopes []string
	for _, child := range children {
		scope, ok := strings.CutPrefix(child, "cells/")
		if !ok || !cellscope.ValidCellScope(scope) || after != nil && *after == scope {
			continue
		}
		if class != nil && !strings.HasPrefix(scope, *class+":") {
			continue
		}
		scopes = append(scopes, scope)
	}
	return scopes
}

func runList(ctx context.Context, env *common.Env, args []string) error {
	options, help, err := parseListing(args, "list")
	if err != nil {
		return err
	}
	if help {
		return common.NewOutput(env, common.Text).Help(listHelp)
	}
	storage, err := options.fleet.Resolve(env, "cellobjects cell list")
	if err != nil {
		return err
	}
	store, err := env.OpenBucket(ctx, storage)
	if err != nil {
		return err
	}
	defer func() { _ = store.Close() }()
	if err := options.checkApp(ctx, store); err != nil {
		return err
	}

	out := common.NewOutput(env, options.format())
	defer func() { _ = out.Finish() }()
	apps, err := common.Apps(ctx, store)
	if err != nil {
		return err
	}
	owners := scope.OwnersOf(apps)
	started := env.Now()
	listed, err := common.List(ctx, out, options.bounds,
		func(ctx context.Context, limit int, resume common.Resume) (common.Page[cell], error) {
			scopes, next, err := cellPage(ctx, store, options, limit, resume)
			page := common.Page[cell]{Next: next}
			for _, scope := range scopes {
				page.Rows = append(page.Rows, cell{scope, len(apps) > 0, owners.Of(scope).String()})
			}
			return page, err
		})
	if err != nil {
		return err
	}
	if err := out.Finish(); err != nil {
		return err
	}
	switch class := options.class; {
	case listed.Printed == 0 && !listed.Abandoned && class != nil:
		env.Note("no cells of class %s", *class)
	case listed.Printed == 0 && !listed.Abandoned:
		env.Note("no cells")
	case options.bounds.All:
		listed.ReportAll(env, "cell", env.Now().Sub(started))
	default:
		listed.Report(env, "cell", "--after")
	}
	return nil
}

type cellEpochs struct {
	scope  string
	epochs []coretypes.Epoch
	base   coretypes.Epoch
	bytes  uint64
}

func (c cellEpochs) Cursor() string { return c.scope }

func (c cellEpochs) JSON() any {
	return map[string]any{"scope": c.scope, "epochs": c.epochs, "base": c.base, "bytes": c.bytes}
}

func (c cellEpochs) Lines() []string {
	names := make([]string, len(c.epochs))
	for i, epoch := range c.epochs {
		names[i] = "e" + strconv.FormatUint(epoch, 10)
	}
	return []string{fmt.Sprintf("%s %s %d bytes (not needed by e%d)", c.scope, strings.Join(names, " "), c.bytes, c.base)}
}

func runGC(ctx context.Context, env *common.Env, args []string) error {
	options, help, err := parseGC(args)
	if err != nil {
		return err
	}
	if help {
		return common.NewOutput(env, common.Text).Help(gcHelp)
	}
	storage, err := options.list.fleet.Resolve(env, "cellobjects cell gc")
	if err != nil {
		return err
	}
	store, err := env.OpenBucket(ctx, storage)
	if err != nil {
		return err
	}
	defer func() { _ = store.Close() }()
	if err := options.list.checkApp(ctx, store); err != nil {
		return err
	}

	out := common.NewOutput(env, options.list.format())
	defer func() { _ = out.Finish() }()
	started := env.Now()
	skipped, broken := 0, 0
	listed, err := common.List(ctx, out, options.list.bounds,
		func(ctx context.Context, limit int, resume common.Resume) (common.Page[cellEpochs], error) {
			scopes, next, err := cellPage(ctx, store, options.list, limit, resume)
			if err != nil {
				return common.Page[cellEpochs]{}, err
			}
			page := common.Page[cellEpochs]{Next: next}
			for _, scope := range scopes {
				row, found, err := unneeded(ctx, store, scope)
				if ctx.Err() != nil {
					return common.Page[cellEpochs]{}, ctx.Err()
				}
				switch {
				case errors.Is(err, ltxerr.ErrTxNotAvailable):
					broken++
					env.Note("%s lacks a package, so none of its epochs is judged: %v", scope, err)
				case err != nil:
					skipped++
					env.Note("skipped %s: %v", scope, err)
				case found:
					page.Rows = append(page.Rows, row)
				}
			}
			return page, nil
		})
	if err != nil {
		return err
	}
	if err := out.Finish(); err != nil {
		return err
	}
	switch {
	case listed.Printed == 0 && !listed.Abandoned && skipped == 0 && broken == 0:
		env.Note("no superseded epochs to delete")
	case options.list.bounds.All:
		listed.ReportAll(env, "cell", env.Now().Sub(started))
	default:
		listed.Report(env, "cell", "--after")
	}
	if skipped > 0 {
		return fmt.Errorf("cellobjects cell gc could not read %d cell(s); the report is incomplete", skipped)
	}
	return nil
}

func unneeded(ctx context.Context, store *bucket.Store, scope string) (row cellEpochs, found bool, err error) {
	place := shelf.New(replicaStore(store), store.Prefix(), scope)
	room, found, err := outcome.Get(place.Read(ctx, math.MaxUint64))
	if err != nil {
		return cellEpochs{}, false, fmt.Errorf("read the packages of %s: %w", scope, err)
	}
	if !found {
		return cellEpochs{}, false, nil
	}
	row = cellEpochs{scope: scope, base: room.Newest}
	for _, folder := range room.Folders {
		there, err := place.Look(ctx, folder)
		if err != nil {
			return cellEpochs{}, false, fmt.Errorf("read the packages of %s: %w", scope, err)
		}
		old := room.Unneeded(room.Newest, there)
		for _, p := range old {
			row.bytes += uint64(p.Bytes)
		}
		if len(old) > 0 {
			row.epochs = append(row.epochs, folder)
		}
	}
	return row, len(row.epochs) > 0, nil
}

type whole struct {
	scope string
	room  shelf.Room
}

func (c whole) Cursor() string { return c.scope }
func (c whole) JSON() any {
	return map[string]any{"scope": c.scope, "save": c.room.UpTo, "packages": len(c.room.Packages), "sum": fmt.Sprintf("%016x", c.room.Sum)}
}
func (c whole) Lines() []string {
	return []string{fmt.Sprintf("%s is whole: save %d, %d packages, sum %016x", c.scope, c.room.UpTo, len(c.room.Packages), c.room.Sum)}
}

func runFsck(ctx context.Context, env *common.Env, args []string) error {
	options, help, err := parseListing(args, "fsck")
	if err != nil {
		return err
	}
	if help {
		return common.NewOutput(env, common.Text).Help(fsckHelp)
	}
	storage, err := options.fleet.Resolve(env, "cellobjects cell fsck")
	if err != nil {
		return err
	}
	store, err := env.OpenBucket(ctx, storage)
	if err != nil {
		return err
	}
	defer func() { _ = store.Close() }()
	if err := options.checkApp(ctx, store); err != nil {
		return err
	}
	out := common.NewOutput(env, options.format())
	defer func() { _ = out.Finish() }()
	bad := 0
	listed, err := common.List(ctx, out, options.bounds, func(ctx context.Context, limit int, resume common.Resume) (common.Page[whole], error) {
		scopes, next, err := cellPage(ctx, store, options, limit, resume)
		page := common.Page[whole]{Next: next}
		for _, scope := range scopes {
			room, found, err := tidy.Fsck(ctx, shelf.New(replicaStore(store), store.Prefix(), scope))
			if ctx.Err() != nil {
				return page, ctx.Err()
			}
			if err != nil {
				bad++
				env.Note("%s is NOT whole: %v", scope, err)
			} else if found {
				page.Rows = append(page.Rows, whole{scope, room})
			}
		}
		return page, err
	})
	if err != nil {
		return err
	}
	if err := out.Finish(); err != nil {
		return err
	}
	listed.Report(env, "cell", "--after")
	if bad > 0 {
		return fmt.Errorf("%d cell(s) are not whole", bad)
	}
	return nil
}

func replicaStore(s *bucket.Store) store.Store {
	return bucketstore.ReadOnly(bucketstore.New(s.Bucket()))
}
