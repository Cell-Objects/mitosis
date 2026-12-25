package main

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/cli/common"
	"github.com/Cell-Objects/mitosis-go/go/internal/deploy"
	"github.com/Cell-Objects/mitosis-go/go/internal/trace"
)

type deployed struct {
	worker, version, location string
	dryRun                    bool
}

func (d deployed) Text() string {
	text := "Current Version ID: " + d.version
	if d.dryRun {
		text += " (dry run; nothing written)"
	}
	return text
}

func (d deployed) JSON() any {
	return map[string]any{
		"worker": d.worker, "version": d.version, "location": d.location, "dry_run": d.dryRun,
	}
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
	started := time.Now()
	err = deployer.Publish(ctx, common.DeployBucket{Store: store}, built)
	if trace.CLI.On() {
		trace.CLI.Event(ctx, "cli.deploy.publish", slog.String("version", built.Version),
			trace.Dur(time.Since(started)), trace.Err(err))
	}
	if err != nil {
		return err
	}
	result.location = store.Scheme() + "://" + store.Name() + "/" + store.Prefix() + built.Prefix
	env.Note("Uploaded %s (%.2f sec)", built.ScriptName, time.Since(started).Seconds())
	env.Note("  %s", result.location)
	if err := out.Row(result); err != nil {
		return err
	}
	env.Note("Nodes adopt this version at their next pointer poll, without a restart.")
	return out.Finish()
}
