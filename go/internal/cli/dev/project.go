package devcmd

import (
	"context"

	"github.com/Cell-Objects/mitosis-go/go/internal/cli/common"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
	"github.com/Cell-Objects/mitosis-go/go/internal/deploy"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/bucket"
)

type Project interface {
	ResolveConfig(given *string) (string, error)
	Deploy(ctx context.Context, store *bucket.Store, config string, report bool) error
}

type deployProject struct {
	deployer deploy.Deployer
	env      *common.Env
}

func newDeployProject(env *common.Env) deployProject {
	return deployProject{env: env, deployer: deploy.Deployer{LookupEnv: env.LookupEnv, Stderr: env.Stderr}}
}

func (p deployProject) ResolveConfig(given *string) (string, error) {
	return deploy.ResolveConfig(given)
}

func (p deployProject) Deploy(ctx context.Context, store *bucket.Store, config string, report bool) error {
	vars, err := deploy.ReadDevVars(config)
	if err != nil {
		return err
	}
	built, err := p.deployer.Build(ctx, deploy.Options{
		Config:      option.Some(config),
		Vars:        vars,
		LocalImages: true,
	})
	if err != nil {
		return err
	}
	if report {
		built.Report(p.env.Stderr, common.Version)
	}
	return p.deployer.Publish(ctx, common.DeployBucket{Store: store}, built)
}
