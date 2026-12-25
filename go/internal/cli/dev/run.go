package devcmd

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/cli/common"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/bucket"
	"github.com/Cell-Objects/mitosis-go/go/internal/trace"
)

type limits struct {
	quiet         time.Duration
	announce      time.Duration
	readyAttempts int
	stop          time.Duration
}

func rustLimits() limits {
	return limits{
		quiet:         150 * time.Millisecond,
		announce:      30 * time.Second,
		readyAttempts: 300,
		stop:          35 * time.Second,
	}
}

type supervisor struct {
	env     *common.Env
	console console
	project Project
	nodes   NodeResolver
	limits  limits
}

func newSupervisor(env *common.Env) *supervisor {
	return &supervisor{
		env:     env,
		console: newConsole(env),
		project: newDeployProject(env),
		nodes:   programResolver{getenv: env.Raw, self: os.Executable},
		limits:  rustLimits(),
	}
}

func (s *supervisor) environ() []string {
	if s.env.Environ != nil {
		return s.env.Environ()
	}
	return os.Environ()
}

func Run(ctx context.Context, env *common.Env, args []string) error {
	return newSupervisor(env).run(ctx, args)
}

func (s *supervisor) run(ctx context.Context, args []string) error {
	options, ok, err := parseArguments(args)
	if err != nil {
		return err
	}
	if !ok {
		return common.NewOutput(s.env, common.Text).Help(helpText)
	}
	named, err := s.project.ResolveConfig(options.project)
	if err != nil {
		return err
	}
	config, err := canonicalPath(named)
	if err != nil {
		return fmt.Errorf("resolve Wrangler config %s: %w", named, err)
	}
	project := filepath.Dir(config)
	state := stateOf(project)
	s.console.header()
	s.console.detail("Project", config)
	s.console.detail("State", state.path)
	if options.clean {
		discarded, err := state.discard()
		if err != nil {
			return err
		}
		if discarded {
			s.console.detail("Clean", "discarded the existing local state")
		} else {
			s.console.detail("Clean", "no local state to discard")
		}
	}
	if err := state.prepare(); err != nil {
		return err
	}
	if !options.stack.logs {
		s.console.detail("Logs", "hidden (use --logs)")
	}
	if !options.stack.watch {
		s.console.detail("Watch", "disabled")
	}
	s.console.progress("opening the local storage")
	database, err := state.openDatabase(ctx)
	if err != nil {
		return err
	}
	return s.serve(ctx, config, options.stack, nodePlan{
		listener: options.stack.listener,
		logs:     options.stack.logs,
		database: database,
		runtime:  state.runtime(),
		name:     fmt.Sprintf("dev-%x", sha256.Sum256([]byte(project)))[:len("dev-")+12],
	})
}

func (s *supervisor) serve(ctx context.Context, config string, options stackOptions, plan nodePlan) error {
	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)
	defer signal.Stop(stop)

	var watcher *projectWatcher
	if options.watch {
		var err error
		if watcher, err = watchProject(filepath.Dir(config), options.watchIgnores); err != nil {
			return err
		}
		defer watcher.Close()
	}

	s.console.progress("building the application")
	if err := s.deploy(ctx, config, plan); err != nil {
		return err
	}
	node, err := s.startNode(plan)
	if err != nil {
		return err
	}
	defer func() { node.kill() }()

	for {
		event, err := s.nextEvent(ctx, node.process, stop, watcher)
		if trace.CLI.On() {
			trace.CLI.Event(ctx, "dev.event", slog.String("event", [...]string{"node_exited", "stop_asked", "project_changed"}[event]), trace.Err(err))
		}
		if err != nil {
			return err
		}
		switch event {
		case nodeExited:
			<-node.output
			return exitResult(node.process)
		case stopAsked:
			s.stopNode(node)
			return nil
		case projectChanged:
			s.console.progress("change detected; rebuilding the application")
			if err := s.deploy(ctx, config, plan); err != nil {
				s.console.failure("reload failed: " + err.Error())
				continue
			}
			s.console.progress("restarting the application")
			s.stopNode(node)
			next, err := s.startNode(plan)
			if err != nil {
				return err
			}
			node = next
		}
	}
}

func (s *supervisor) deploy(ctx context.Context, config string, plan nodePlan) (err error) {
	if trace.CLI.On() {
		began := time.Now()
		defer func() {
			trace.CLI.Event(ctx, "dev.deploy", slog.String("config", config), slog.String("store", plan.database),
				trace.Dur(time.Since(began)), trace.Err(err))
		}()
	}
	store, err := bucket.OpenDev(plan.database)
	if err != nil {
		return err
	}
	defer func() {
		if closed := store.Close(); err == nil {
			err = closed
		}
	}()
	return s.project.Deploy(context.WithoutCancel(ctx), store, config, plan.logs)
}

type nodeEvent uint8

const (
	nodeExited nodeEvent = iota
	stopAsked
	projectChanged
)

func (s *supervisor) nextEvent(ctx context.Context, node *process, stop <-chan os.Signal, watcher *projectWatcher) (nodeEvent, error) {
	var changes <-chan struct{}
	var failed <-chan error
	if watcher != nil {
		changes, failed = watcher.changes, watcher.failed
	}
	var quiet <-chan time.Time
	for {
		event := projectChanged
		select {
		case <-node.exited:
			return nodeExited, nil
		case <-stop:
			event = stopAsked
		case <-ctx.Done():
			event = stopAsked
		case err := <-failed:
			return 0, err
		case <-changes:
			quiet = time.After(s.limits.quiet)
			continue
		case <-quiet:
		}
		if node.hasExited() {
			return nodeExited, nil
		}
		if event == projectChanged && len(stop) > 0 {
			continue
		}
		return event, nil
	}
}

func exitResult(node *process) error {
	var failure *exec.ExitError
	if node.err != nil && !errors.As(node.err, &failure) {
		return fmt.Errorf("wait for the local cellobjects node: %w", node.err)
	}
	if state := node.command.ProcessState; !state.Success() {
		return fmt.Errorf("the local cellobjects node exited with %s", describeExit(state))
	}
	return nil
}
