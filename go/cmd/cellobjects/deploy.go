package main

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/cli/common"
	"github.com/Cell-Objects/mitosis-go/go/internal/deploy"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/bucket"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/protocol"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/scope"
	"github.com/Cell-Objects/mitosis-go/go/internal/servicebindings/scripts"
	"github.com/Cell-Objects/mitosis-go/go/internal/trace"
)

type deployed struct {
	worker, version, location string
	primary                   string
	dryRun                    bool
}

func (d deployed) Lines() []string {
	text := "Current Version ID: " + d.version
	if d.dryRun {
		text += " (dry run; nothing written)"
	}
	return []string{text}
}

func (d deployed) JSON() any {
	row := map[string]any{
		"worker": d.worker, "version": d.version, "location": d.location, "dry_run": d.dryRun,
	}
	if !d.dryRun {
		row["primary"] = d.primary
	}
	return row
}

func runDeploy(ctx context.Context, env *common.Env, args []string) error {
	options, ok, err := deploy.ParseArguments(args)
	if err != nil {
		return err
	}
	if !ok {
		return common.NewOutput(env, common.Text).Help(deploy.HelpText())
	}
	flags := common.FleetFlags{Bucket: options.Bucket, Endpoint: options.Endpoint, Region: options.Region}.WithEnvironment(env)
	if !options.DryRun && flags.Bucket.IsNone() {
		return errors.New("cellobjects deploy requires --bucket s3://NAME, gs://NAME or az://CONTAINER (or CELLOBJECTS_BUCKET)")
	}
	deployer := deploy.Deployer{LookupEnv: env.LookupEnv, Stderr: env.Stderr}
	built, err := deployer.Build(ctx, options)
	if trace.CLI.On() {
		attrs := []slog.Attr{slog.Bool("dry_run", options.DryRun), slog.Bool("json", options.JSON),
			slog.Bool("bucket", flags.Bucket.IsSome()), trace.Err(err)}
		if built != nil {
			attrs = append(attrs, trace.Out(map[string]any{
				"script": built.ScriptName, "version": built.Version, "prefix": built.Prefix,
				"modules": len(built.Modules), "required_features": built.Manifest.RequiredFeatures,
				"assets": built.Assets != nil, "images": len(built.Images),
			}))
		}
		trace.CLI.Event(ctx, "cli.deploy.build", attrs...)
	}
	if err != nil {
		return err
	}
	built.Report(env.Stderr, common.Version)
	format := common.Text
	if options.JSON {
		format = common.JSON
	}
	out := common.NewOutput(env, format)
	result := deployed{worker: built.ScriptName, version: built.Version, dryRun: options.DryRun}
	if options.DryRun {
		if err := built.CheckAlone(); err != nil {
			return err
		}
		if err := out.Row(result); err != nil {
			return err
		}
		return out.Finish()
	}

	store, err := env.OpenBucket(ctx, common.Storage{
		Bucket: flags.Bucket.Value, Endpoint: flags.Endpoint, Region: flags.Region.UnwrapOr("us-east-1"),
	})
	if err != nil {
		return err
	}
	defer func() { _ = store.Close() }()
	app := options.Place.App
	err = common.CheckApp(ctx, store, app)
	wrong, _ := errors.AsType[*common.AppError](err)
	switch {
	case wrong != nil && (wrong.New || wrong.Missing && options.Place.Primary):
	case wrong != nil && wrong.Missing:
		return fmt.Errorf("%w. If this is to be the fleet's own application beside them: --primary", err)
	case err != nil:
		return err
	}
	err = deploy.CheckObjects(ctx, store.Lookup, common.Place(store, scope.App{}), app, cmp.Or(options.Place.Rename, built.ScriptName))
	if same, ok := errors.AsType[*scripts.SameObjects](err); ok && same.Own && same.Shared {
		env.Note("warning: %s", same)
	} else if err != nil && bucket.KindOf(err) != bucket.KindPermissionDenied {
		return err
	}
	application, err := store.Under(app.Folder())
	if err != nil {
		return err
	}
	started := time.Now()
	pointer, err := deployer.Publish(ctx, common.DeployBucket{Store: application}, built)
	if trace.CLI.On() {
		trace.CLI.Event(ctx, "cli.deploy.publish", slog.String("version", built.Version),
			trace.Dur(time.Since(started)), trace.Err(err))
	}
	if err != nil {
		return err
	}
	result.primary = pointer.ScriptName.UnwrapOr("")
	result.location = common.Place(store, app) + built.Prefix
	env.Note("Uploaded %s (%.2f sec)", built.ScriptName, time.Since(started).Seconds())
	env.Note("  %s", result.location)
	if err := out.Row(result); err != nil {
		return err
	}
	if place := placeOf(built, pointer); place != "" {
		env.Note("%s", place)
	}
	if wrong != nil && wrong.New {
		others := ""
		if wrong.Apps != "" {
			others = ", which has: " + wrong.Apps
		}
		env.Note("%s is new in %s%s. A node serves it when --dedicated-apps names it.", app, common.Place(store, scope.App{}), others)
	} else {
		env.NoteOwn(ctx, store, app)
	}
	env.Note(adoption)
	return out.Finish()
}

const adoption = "Nodes adopt this at their next look at the bucket, without a restart. " +
	"A node that cannot build it goes on with what it runs and logs deployment_adoption_failed; " +
	"if it restarts before that is repaired, it serves nothing."

func placeOf(built *deploy.Built, application protocol.DeployPointer) string {
	name, primary := built.ScriptName, application.ScriptName.UnwrapOr("")
	text := name + " " + built.Version + " is deployed"
	switch old := built.Place.Replace; {
	case built.Place.Rename != "":
		text += fmt.Sprintf(". It is %s under a new name, and keeps its objects, workflows and schedules", built.Place.Rename)
	case old != "":
		text += fmt.Sprintf(" in the place of %s, which left the application. "+
			"The objects and workflows of %s stay in the bucket; %s starts without them", old, old, name)
	case len(application.OtherScripts) == 0:
		return ""
	}
	text += ". The application is " + primary + "."
	if name != primary {
		text += " To make " + name + " the application: --primary."
	}
	return text
}
