package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/alarm"
	"github.com/Cell-Objects/mitosis-go/go/internal/cli/common"
	"github.com/Cell-Objects/mitosis-go/go/internal/egress/dial"
	"github.com/Cell-Objects/mitosis-go/go/internal/egress/fetch"
	"github.com/Cell-Objects/mitosis-go/go/internal/egress/weburl"
	"github.com/Cell-Objects/mitosis-go/go/internal/enginehost"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/bucket"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/peerauth"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/place"
	"github.com/Cell-Objects/mitosis-go/go/internal/ingress/listen"
	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
	"github.com/Cell-Objects/mitosis-go/go/internal/node"
	policyline "github.com/Cell-Objects/mitosis-go/go/internal/policy/line"
	policyoutcome "github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
	"github.com/Cell-Objects/mitosis-go/go/internal/trace"
)

const (
	engineProgramVar  = "CELLOBJECTS_ENGINE_BIN"
	engineProgramName = "cellobjects-engine"
	engineDigestVar   = "CELLOBJECTS_ENGINE_SHA256"
)

func main() {
	env := common.System()
	if err := run(env, os.Args[1:]); err != nil {
		if errors.Is(err, node.ErrStoppedWaiting) {
			dieBySignal()
		}
		bootFailure(os.Stdout, err)
		common.PrintError(env.Stderr, err)
		os.Exit(1)
	}
}

func run(env *common.Env, args []string) error {
	if err := makePrivate(env); err != nil {
		return fmt.Errorf("make the node's environment private: %w", err)
	}
	if err := env.LoadFile(args); err != nil {
		return err
	}
	if err := env.ValidateEnvironment(); err != nil {
		return err
	}
	settings, request, err := common.ParseSettings(env, args, false)
	switch {
	case err != nil:
		return err
	case request == common.RequestHelp:
		return common.PrintHelp(env)
	case request == common.RequestVersion:
		return common.PrintVersion(env)
	case settings.ControlPlane:
		return errors.New("the Go node does not run under the control plane yet; pass --no-control-plane")
	}
	if err := env.CheckNode(); err != nil {
		return err
	}
	lines, err := policyline.Read(env.Lookup)
	if err != nil {
		return err
	}
	voters, machine, err := clockVote(env, settings)
	if err != nil {
		return err
	}
	if err := refuseUnstableNode(env); err != nil {
		return err
	}
	stdout := logline.NewLossy(env.Stdout, logline.QueuedLines)
	defer func() { _ = stdout.Close() }()
	records := newRecordHandler(stdout, logFilter(env))
	log := slog.New(fleetTime{records})
	slog.SetDefault(log)
	logSettings(log, env)
	if err := checkClocks(log); err != nil {
		return err
	}
	data, temporary, err := dataDir(env)
	if err != nil {
		return err
	}
	hint := "every node needs a data directory of its own (CELLOBJECTS_WATCH)"
	if settings.DevStore != "" {
		hint = "another `cellobjects dev` runs for this project"
	}
	release, err := lockDataDir(data, temporary, hint)
	if err != nil {
		return err
	}
	defer release()
	name, err := nodeName(env, data, log)
	if err != nil {
		return err
	}
	here, err := place.Open(data, name)
	if err != nil {
		return err
	}
	defer startTrace(env, log, data, name)()
	egressMode, egressModeSet := env.Raw(dial.ModeVar)
	egressAllow, _ := env.Raw(dial.AllowVar)
	egress, err := dial.FromSettings(egressMode, egressModeSet, egressAllow)
	if err != nil {
		return err
	}
	logEgress(log, egress, egressAllow, fetch.ProxyFromEnvironment())

	enginePath, err := engineProgram(env)
	if err != nil {
		return err
	}
	engine, err := openEngineProgram(env, enginePath)
	if err != nil {
		return err
	}
	defer func() { _ = engine.Close() }()
	token, err := policyoutcome.Optional(env.OperatorToken())
	if err != nil {
		return err
	}
	requires := "does not require"
	if token.IsSome() {
		requires = "requires"
	}
	log.Info(fmt.Sprintf("internal listener %s Authorization: Bearer (%s)", requires, common.OperatorTokenVar),
		"event", "operator_token", "required", token.IsSome())
	public, err := listen.Public(settings.Listen, lines.Visitor.Probes)
	if err != nil {
		return err
	}
	defer func() { _ = public.Close() }()
	advertise, _ := settings.Advertise.Get()
	internal, err := listen.BindInternal(settings.InternalListen, advertise, settings.UnsafePublicAdvertise, lines.Peer.Probes())
	if err != nil {
		return err
	}
	defer func() { _ = internal.Close() }()
	listen.RaiseFileLimit(log)

	ctx, stop := signalContext()
	defer stop()
	store, leaseStore, replicaStore, err := openStore(ctx, env, settings, lines.Bucket)
	if err != nil {
		return err
	}
	defer closeStore("data", store)
	if leaseStore != store {
		defer closeStore("lease", leaseStore)
	}
	if replicaStore != store {
		defer closeStore("replica", replicaStore)
	}
	if err := probeStorage(ctx, store, log); err != nil {
		return err
	}
	alarm.WarnOfOldNotes(ctx, store, log)
	trace.SetProcess("node:" + name)
	poll, _, err := policyoutcome.Get(env.Positive("CELLOBJECTS_DEPLOY_POLL_S"))
	if err != nil {
		return err
	}
	budget, _, err := policyoutcome.Get(env.Positive("CELLOBJECTS_SHUTDOWN_TOTAL_MS"))
	if err != nil {
		return err
	}
	maxBody, _, err := policyoutcome.Get(env.Positive("CELLOBJECTS_MAX_REQUEST_BODY_BYTES"))
	if err != nil {
		return err
	}
	threads, _, err := policyoutcome.Get(env.Positive("CELLOBJECTS_TOKIO_THREADS"))
	if err != nil {
		return err
	}
	handlerBudget, _, err := policyoutcome.Get(env.Positive("CELLOBJECTS_HANDLER_BUDGET_S"))
	if err != nil {
		return err
	}
	key, err := peerauth.LoadOrCreate(ctx, common.Secrets{Store: store})
	if err != nil {
		return err
	}
	var apps node.AppsFile
	if settings.DedicatedAppsFile != "" {
		apps, err = node.ReadDedicatedApps(settings.DedicatedAppsFile)
		if err != nil {
			return err
		}
	}
	return node.Run(ctx, node.Config{DedicatedApps: apps.Apps, ServesCustomers: apps.ServesCustomers,
		Log: log, Bucket: common.Secrets{Store: store}, Name: name, Region: settings.Storage.Region.UnwrapOr("us-east-1"),
		Engine: enginehost.Spec{
			Class: enginehost.Dedicated, Program: engine, Env: enginehost.Environment(os.Environ()),
			DataDir: filepath.Join(data, "engines", "main"), WorkerThreads: uint32(threads),
			HandlerBudget: time.Duration(handlerBudget) * time.Second,
			CallerWaits:   lines.Waits.CallerWaits, NobodyWaits: lines.Waits.NobodyWaits, AlarmRun: lines.Waits.AlarmRun,
			WorkerNotReading: lines.Worker.NotReading,
			Settings:         enginehost.Settings(env.Lookup),
		},
		EngineTiming: enginehost.Timing{Probe: lines.Engine.Ask, StallKill: lines.Engine.Silent},
		EngineOutput: records.writeLine,
		Console:      records.console,
		Public:       public, Internal: internal, Advertise: internal.Advertise.String(), Announce: env.Stdout,
		OperatorToken: token.UnwrapOr(""), TrustForwarded: settings.TrustForwardedHeaders,
		ShowErrors:   settings.DevStore != "",
		ParsesAsURL:  func(url string) bool { _, err := weburl.Parse(url); return err == nil },
		PollInterval: time.Duration(poll) * time.Second, StopBudget: time.Duration(budget) * time.Millisecond,
		MaxBody: int64(maxBody), Getenv: env.Lookup, Durable: store, LeaseStore: leaseStore, ReplicaStore: replicaStore, PeerKey: &key, Machine: machine, ClockVoters: voters, StateDir: filepath.Join(data, "node"),
		DataRoot: data, Place: here, Stderr: env.Stderr, Lines: lines, Settings: env.Sets(),
		TraceEngine: env.Setting("CELLOBJECTS_TRACE_ENGINE") == "1",
		Egress:      egress,
		Exit:        func(code int) { _ = stdout.Close(); os.Exit(code) },
		LogDropped:  stdout.Dropped,
	})
}

func closeStore(name string, store *bucket.Store) {
	if err := store.Close(); err != nil && trace.Node.On() {
		trace.Node.Event(context.Background(), "node.store_close_failed", slog.String("store", name), trace.Err(err))
	}
}

func openEngineProgram(env *common.Env, path string) (*enginehost.Program, error) {
	program, err := enginehost.OpenProgram(path, strings.TrimSpace(env.Setting(engineDigestVar)))
	var mismatch *enginehost.MismatchError
	if errors.As(err, &mismatch) {
		return nil, fmt.Errorf("%w, which %s names", err, engineDigestVar)
	}
	return program, err
}

func engineProgram(env *common.Env) (string, error) {
	if named := env.Setting(engineProgramVar); named != "" {
		path, err := exec.LookPath(named)
		if err != nil {
			return "", fmt.Errorf("%s does not name a program: %w", engineProgramVar, err)
		}
		return path, nil
	}
	self, err := os.Executable()
	if err != nil {
		return "", fmt.Errorf("locate cellobjects-node: %w", err)
	}
	path, found, err := policyoutcome.Get(policyoutcome.File(exec.LookPath(filepath.Join(filepath.Dir(self), engineProgramName))))
	if err != nil {
		return "", err
	}
	if found {
		return path, nil
	}
	path, err = exec.LookPath(engineProgramName)
	if err != nil {
		return "", fmt.Errorf("no %s beside cellobjects-node or on PATH; set %s to the engine program: %w",
			engineProgramName, engineProgramVar, err)
	}
	return path, nil
}

func logSettings(log *slog.Logger, env *common.Env) {
	attrs := []any{"event", "settings", "file", env.FilePath}
	for _, set := range env.Sets() {
		attrs = append(attrs, slog.String(set.Name, set.Value+" ("+set.From.String()+")"))
	}
	log.Info("settings", attrs...)
}
