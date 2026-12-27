package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"strings"
	"syscall"

	cellcmd "github.com/Cell-Objects/mitosis-go/go/internal/cli/cell"
	"github.com/Cell-Objects/mitosis-go/go/internal/cli/common"
	d1cmd "github.com/Cell-Objects/mitosis-go/go/internal/cli/d1"
	devcmd "github.com/Cell-Objects/mitosis-go/go/internal/cli/dev"
	diagnosecmd "github.com/Cell-Objects/mitosis-go/go/internal/cli/diagnose"
	kvcmd "github.com/Cell-Objects/mitosis-go/go/internal/cli/kv"
	queuecmd "github.com/Cell-Objects/mitosis-go/go/internal/cli/queue"
	r2cmd "github.com/Cell-Objects/mitosis-go/go/internal/cli/r2"
	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/config"
	"github.com/Cell-Objects/mitosis-go/go/internal/trace"
)

type command func(ctx context.Context, env *common.Env, args []string) error

var commands = map[string]command{
	"deploy":      runDeploy,
	"delete":      runDelete,
	"dev":         devcmd.Run,
	"cell":        cellcmd.Run,
	"d1":          d1cmd.Run,
	"kv":          kvcmd.Run,
	"queue":       queuecmd.Run,
	"r2":          r2cmd.Run,
	"diagnose":    diagnosecmd.Run,
	"connect":     notInThisBuild("cellobjects connect"),
	"credentials": notInThisBuild("cellobjects credentials"),
	"token":       notInThisBuild("cellobjects token"),
	"disconnect":  notInThisBuild("cellobjects disconnect"),
}

func main() {
	signal.Notify(make(chan os.Signal, 1), syscall.SIGPIPE)
	os.Exit(execute(context.Background(), common.System(), os.Args[1:]))
}

func execute(ctx context.Context, env *common.Env, args []string) int {
	stop := startTrace(env, args)
	defer stop()
	ctx, span := trace.CLI.Begin(ctx, "cli.command", slog.String("command", commandWord(args)),
		slog.Any("flags", flagNames(args)), slog.Int("args", len(args)))
	err := dispatch(ctx, env, args)
	code := 0
	if err != nil {
		common.PrintError(env.Stderr, err)
		code = 1
	}
	span.End(slog.Int("exit", code), trace.Err(err))
	return code
}

func startTrace(env *common.Env, args []string) (stop func()) {
	file := config.CacheDir(env.Raw)
	if file != "" {
		file = filepath.Join(file, "cellobjects", "trace", "cli.trace")
	}
	_, stop = trace.Start(trace.FromEnv(env.Raw), file, "cli:"+commandWord(args))
	return stop
}

func commandWord(args []string) string {
	if len(args) > 0 {
		if _, ok := commands[args[0]]; ok {
			return args[0]
		}
	}
	return "node"
}

func flagNames(args []string) []string {
	var names []string
	for _, arg := range args {
		if arg == "--" {
			break
		}
		if strings.HasPrefix(arg, "-") {
			name, _, _ := strings.Cut(arg, "=")
			names = append(names, name)
		}
	}
	return names
}

func dispatch(ctx context.Context, env *common.Env, args []string) error {
	original := environment(env)
	if err := env.ValidateEnvironment(); err != nil {
		return err
	}
	logTo := env.Stderr
	if len(args) > 0 && args[0] == "dev" {
		logTo = env.Stdout
	}
	slog.SetDefault(slog.New(logline.New(logTo, logFilter(env, args))))
	if len(args) > 0 {
		if run, ok := commands[args[0]]; ok {
			return run(ctx, env, args[1:])
		}
	}
	return runNode(env, args, original)
}

func environment(env *common.Env) []string {
	if env.Environ != nil {
		return env.Environ()
	}
	return os.Environ()
}

func runNode(env *common.Env, args []string, original []string) error {
	_, request, err := common.ParseSettings(env, args, false)
	switch {
	case err != nil:
		return err
	case request == common.RequestHelp:
		return common.PrintHelp(env)
	case request == common.RequestVersion:
		return common.PrintVersion(env)
	}
	program, err := devcmd.NodeProgram(env)
	if err != nil {
		return err
	}
	variables := environment(env)
	for _, entry := range original {
		if strings.HasPrefix(entry, "CELLD_") && !slices.Contains(variables, entry) {
			variables = append(variables, entry)
		}
	}
	if trace.CLI.On() {
		trace.CLI.Event(context.Background(), "cli.node.exec", slog.String("program", program),
			slog.Any("flags", flagNames(args)), slog.Int("celld_names", len(variables)-len(environment(env))))
	}
	if err := execNode(program, append([]string{program}, args...), variables); err != nil {
		return fmt.Errorf("run the node program %s: %w", program, err)
	}
	return nil
}

var execNode = syscall.Exec

func notInThisBuild(what string) command {
	return func(context.Context, *common.Env, []string) error { return refuse(what) }
}

func refuse(what string) error {
	return errors.New(what + " is not in this Go build of cellobjects; use the Rust cellobjects binary")
}

func logFilter(env *common.Env, args []string) *logline.Filter {
	if len(args) > 0 && args[0] == "dev" && !slices.Contains(args, "--logs") {
		filter, _ := logline.Parse("error")
		return filter
	}
	return logline.FromEnv(env.Raw("RUST_LOG"))
}
