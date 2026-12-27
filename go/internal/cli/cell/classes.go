package cellcmd

import (
	"context"
	"errors"
	"fmt"

	"github.com/Cell-Objects/mitosis-go/go/internal/cli/common"
	"github.com/Cell-Objects/mitosis-go/go/internal/explorer"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
)

type classRow struct{ class, script string }

func (c classRow) Lines() []string { return []string{c.class + "  (" + c.script + ")"} }
func (c classRow) JSON() any       { return map[string]string{"class": c.class, "script": c.script} }

func runClasses(ctx context.Context, env *common.Env, args []string) error {
	options, help, err := parseClasses(args)
	if err != nil {
		return refused(env, args, err)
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
	if err := common.CheckApp(ctx, store, storage.App); err != nil {
		return failed(out, options.json, err)
	}
	live, found, err := outcome.Get(explorer.New(replicaStore(store), store.Prefix()).Live(ctx, storage.App))
	if err != nil {
		return failed(out, options.json, err)
	}
	for _, class := range live.Classes() {
		if err := out.Row(classRow{class, live.ScriptOf[class]}); err != nil {
			return err
		}
	}
	switch {
	case len(live.Broken) > 0:
		return failed(out, options.json, fmt.Errorf("the list is not whole: %w", errors.Join(live.Broken...)))
	case !found:
		env.Note("nothing is deployed here")
	case len(live.ScriptOf) == 0:
		env.Note("%s has no Durable Object classes", live.Script)
	}
	return out.Finish()
}
