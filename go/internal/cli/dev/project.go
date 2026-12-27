package devcmd

import (
	"context"
	"fmt"

	"github.com/Cell-Objects/mitosis-go/go/internal/cli/common"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
	"github.com/Cell-Objects/mitosis-go/go/internal/deploy"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/bucket"
)

type Project interface {
	ResolveConfig(given *string) (string, error)
	Deploy(ctx context.Context, store *bucket.Store, configs []string, report bool) error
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

func (p deployProject) Deploy(ctx context.Context, store *bucket.Store, configs []string, report bool) error {
	var all []*deploy.Built
	for _, config := range configs {
		built, err := p.build(ctx, config)
		if err != nil && len(configs) > 1 {
			err = fmt.Errorf("%s: %w", config, err)
		}
		if err != nil {
			return err
		}
		if report {
			built.Report(p.env.Stderr, common.Version)
		}
		all = append(all, built)
	}
	_, err := p.deployer.PublishWhole(ctx, common.DeployBucket{Store: store}, all)
	return err
}

func (p deployProject) build(ctx context.Context, config string) (*deploy.Built, error) {
	vars, err := deploy.ReadDevVars(config)
	if err != nil {
		return nil, err
	}
	return p.deployer.Build(ctx, deploy.Options{
		Config:      option.Some(config),
		Vars:        vars,
		LocalImages: true,
	})
}
