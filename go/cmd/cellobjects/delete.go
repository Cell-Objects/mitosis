package main

import (
	"context"
	"log/slog"
	"strings"

	"github.com/Cell-Objects/mitosis-go/go/internal/cli/common"
	"github.com/Cell-Objects/mitosis-go/go/internal/deploy"
	"github.com/Cell-Objects/mitosis-go/go/internal/trace"
)

const deleteHelp = `cellobjects delete — take a script out of the application

USAGE:
  cellobjects delete SCRIPT --bucket [s3://|gs://|az://]NAME[/PREFIX] [OPTIONS]

SCRIPT is the ` + "`name`" + ` in the Wrangler config that deployed it.

Nothing the script stored is deleted. Its objects and its workflows wait in the
bucket, and go on when a script of that name is deployed again. A queue that no
script consumes keeps its messages for four days.

The primary script, the one visitors reach, cannot be deleted: deploy another
one with --primary first, or in its place with --replace. A script that another
one binds cannot be deleted either: deploy that one without the binding first.

OPTIONS:
` + common.FleetHelp + `
  -h, --help          Show this help`

func runDelete(ctx context.Context, env *common.Env, args []string) error {
	script, flags, ok, err := parseDelete(args)
	if err != nil {
		return err
	}
	if !ok {
		return common.NewOutput(env, common.Text).Help(deleteHelp)
	}
	storage, err := flags.Resolve(env, "cellobjects delete")
	if err != nil {
		return err
	}
	store, err := env.OpenBucket(ctx, storage)
	if err != nil {
		return err
	}
	defer func() { _ = store.Close() }()
	if err := common.CheckApp(ctx, store, storage.App); err != nil {
		return err
	}
	application, err := store.Under(storage.App.Folder())
	if err != nil {
		return err
	}
	broken, err := deploy.Remove(ctx, common.DeployBucket{Store: application}, script)
	if trace.CLI.On() {
		trace.CLI.Event(ctx, "cli.delete", slog.String("script", script), slog.Int("broken", len(broken)), trace.Err(err))
	}
	if err != nil {
		return err
	}
	for _, reason := range broken {
		env.Note("warning: %s. Until that script is deployed again, replaced or deleted, every other deploy is refused.", reason)
	}
	env.NoteOwn(ctx, store, storage.App)
	env.Note("%s left the application. Nothing it stored is deleted. Its objects and its workflows wait in the bucket, "+
		"and go on if a script named %s is deployed again.", script, script)
	return nil
}

func parseDelete(args []string) (script string, flags common.AppFlags, ok bool, err error) {
	value := func(flag string) (string, error) {
		if len(args) == 0 {
			return "", common.Usagef("%s requires a value", flag)
		}
		next := args[0]
		args = args[1:]
		return next, nil
	}
	for len(args) > 0 {
		arg := args[0]
		args = args[1:]
		if arg == "--help" || arg == "-h" {
			return "", flags, false, nil
		}
		taken, err := flags.Consume(arg, value)
		switch {
		case err != nil:
			return "", flags, false, err
		case taken:
		case strings.HasPrefix(arg, "-"):
			return "", flags, false, common.Usagef("unknown option: %s; run `cellobjects delete --help` for usage", arg)
		case script != "":
			return "", flags, false, common.Usagef("cellobjects delete takes one script, and already has one: %s", arg)
		default:
			script = arg
		}
	}
	if script == "" {
		return "", flags, false, common.Usagef("cellobjects delete needs the name of a script")
	}
	return script, flags, true, nil
}
