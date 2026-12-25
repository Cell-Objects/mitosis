package cellcmd

import (
	"context"

	"github.com/Cell-Objects/mitosis-go/go/internal/cli/common"
	"github.com/Cell-Objects/mitosis-go/go/internal/explorer"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
)

type classRow string

func (c classRow) Text() string { return string(c) }
func (c classRow) JSON() any    { return map[string]string{"class": string(c)} }

func runClasses(ctx context.Context, env *common.Env, args []string) error {
	options, help, err := parseClasses(args)
	if err != nil {
		return err
	}
	if help {
		return common.NewOutput(env, common.Text).Help(classesHelp)
	}
	storage, err := options.fleet.Resolve(env, "cellobjects cell classes")
	if err != nil {
		return err
	}
	store, err := env.OpenBucket(ctx, storage)
	if err != nil {
		return err
	}
	defer func() { _ = store.Close() }()

	out := common.NewOutput(env, options.format())
	live, found, err := outcome.Get(explorer.New(replicaStore(store), store.Prefix()).Live(ctx, options.app))
	if err != nil {
		return failed(out, options.json, err)
	}
	for _, class := range live.Classes {
		if err := out.Row(classRow(class)); err != nil {
			return err
		}
	}
	switch {
	case !found:
		env.Note("nothing is deployed here")
	case len(live.Classes) == 0:
		env.Note("%s has no Durable Object classes", live.Script)
	}
	return out.Finish()
}
