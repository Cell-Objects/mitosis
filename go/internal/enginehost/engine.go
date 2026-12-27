package enginehost

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"math/rand/v2"
	"net"
	"os"
	"os/exec"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/engine/conn"
	"github.com/Cell-Objects/mitosis-go/go/internal/engine/registry"
	"github.com/Cell-Objects/mitosis-go/go/internal/engine/wire"
	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/parts"
	"github.com/Cell-Objects/mitosis-go/go/internal/trace"
)

var ErrClosed = errors.New("the engine host is closed")

var wsRanges atomic.Uint64

type UnavailableError struct {
	Engine string
	Cause  error
}

func (e *UnavailableError) Error() string {
	if e.Cause == nil {
		return fmt.Sprintf("engine %s is starting", e.Engine)
	}
	return fmt.Sprintf("engine %s is restarting: %v", e.Engine, e.Cause)
}

func (e *UnavailableError) Unwrap() error { return e.Cause }

type PermanentError struct{ Err error }

func (e *PermanentError) Error() string { return e.Err.Error() }
func (e *PermanentError) Unwrap() error { return e.Err }

type Options struct {
	Log     *slog.Logger `required:"the node's log"`
	Timing  Timing
	Output  func(engine, line string)                                                                            `optional:"the engine's lines go to the node's log"`
	Prepare func(ctx context.Context, instance *Instance) error                                                  `required:"loads the deployment into a new engine and gives it its replicator"`
	Handle  func(ctx context.Context, instance *Instance, message *wire.FromEngine)                              `required:"receives the engine's events"`
	Serve   func(ctx context.Context, instance *Instance, request *conn.Request[*wire.FromEngine]) (work func()) `required:"answers the engine's requests"`
	Ended   func(instance *Instance, owner conn.Owner)                                                           `required:"frees what a request held once the engine is done with it"`
	Orphan  func(instance *Instance, message *wire.FromEngine)                                                   `required:"cancels the streams of an answer nobody waits for"`
	Invalid func(instance *Instance, message *wire.FromEngine, why *conn.Refusal)                                `required:"fails whoever waits for an event that was refused"`
	Allowed func(cell string) bool                                                                               `required:"says which cells the engine may name"`
	Trace   func(instance *Instance, message *wire.FromEngine)                                                   `optional:"no record for each message of an engine (CELLOBJECTS_TRACE_ENGINE)"`
	Lost    func(instance *Instance, cause error)                                                                `required:"fences the cells of an engine that died"`
}

func AnyOf(sets ...func(cell string) bool) func(cell string) bool {
	return func(cell string) bool {
		for _, allowed := range sets {
			if allowed != nil && allowed(cell) {
				return true
			}
		}
		return false
	}
}

type Instance struct {
	Node      *conn.Node
	Pid       int
	Run       uint64
	ID        string
	FirstWsId uint64

	command *exec.Cmd
	output  *tail
	started time.Time
	stalled atomic.Pointer[string]
	stop    chan struct{}
	once    sync.Once
	exited  chan struct{}
	dead    chan struct{}
	memory  *memoryKills
	reaping sync.Mutex
	reaped  bool
	killed  bool
}

func (i *Instance) Dead() <-chan struct{} { return i.dead }

func (i *Instance) Kill() { i.once.Do(func() { close(i.stop) }) }

func (i *Instance) kill() {
	i.reaping.Lock()
	defer i.reaping.Unlock()
	if !i.reaped {
		i.killed = i.killed || !exiting(i.command.Process.Pid)
		killGroup(i.command)
	}
}

func (i *Instance) cause() (killer, error) {
	i.reaping.Lock()
	killed := i.killed
	i.reaping.Unlock()
	ended := deathOf(i.command.ProcessState, killed, i.memory)
	if was := i.stalled.Load(); was != nil {
		return ended.by, fmt.Errorf("it gave no sign of life and was killed (%s; its threads before: %s)", ended, *was)
	}
	if err := i.Node.Err(); err != nil && !errors.Is(err, conn.ErrPeerGone) && !errors.Is(err, conn.ErrClosed) {
		return ended.by, fmt.Errorf("%s: %w", ended, err)
	}
	return ended.by, errors.New(ended.String())
}

type Engine struct {
	spec    Spec
	options Options
	timing  Timing
	log     *slog.Logger
	shared  *shared

	demand  chan struct{}
	park    chan struct{}
	cancel  context.CancelFunc
	stopped chan struct{}

	mu       sync.Mutex
	current  *Instance
	last     error
	broken   bool
	closed   bool
	changed  chan struct{}
	runs     uint64
	restarts uint64

	unansweredCount atomic.Uint64
	invalidCounts   [registry.Reasons]atomic.Uint64
}

type shared struct {
	explained explained
	cut       sync.Once
}

func start(spec Spec, options Options, previousRuns uint64, shared *shared) (*Engine, error) {
	if err := spec.Sandbox.check(); err != nil {
		return nil, err
	}
	if spec.ID == "" || spec.Program == nil {
		return nil, errors.New("enginehost: ID and Program are required")
	}
	if err := parts.Check(options); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	e := &Engine{
		spec: spec, options: options, timing: options.Timing.withDefaults(), runs: previousRuns,
		log:    options.Log.With("engine", spec.ID, "class", spec.Class.String()),
		shared: shared, cancel: cancel, stopped: make(chan struct{}), changed: make(chan struct{}),
	}
	e.demand = make(chan struct{})
	if !spec.OnDemand {
		e.Wake()
	}
	go e.supervise(ctx)
	return e, nil
}

func (e *Engine) Wake() {
	e.mu.Lock()
	defer e.mu.Unlock()
	select {
	case <-e.demand:
	default:
		close(e.demand)
	}
}

func (e *Engine) Cold() bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	select {
	case <-e.demand:
		return false
	default:
		return true
	}
}

func (e *Engine) Park(expected *Instance) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	if expected == nil || e.current != expected || e.closed {
		return false
	}
	e.current = nil
	e.demand = make(chan struct{})
	close(e.park)
	close(e.changed)
	e.changed = make(chan struct{})
	return true
}

func (e *Engine) ID() string { return e.spec.ID }

func (e *Engine) Current() (*Instance, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.currentLocked()
}

func (e *Engine) currentLocked() (*Instance, error) {
	switch {
	case e.closed:
		return nil, ErrClosed
	case e.broken:
		return nil, fmt.Errorf("engine %s does not start: %w", e.spec.ID, e.last)
	case e.current == nil:
		return nil, &UnavailableError{Engine: e.spec.ID, Cause: e.last}
	}
	return e.current, nil
}

func (e *Engine) Wait(ctx context.Context) (*Instance, error) {
	for {
		e.mu.Lock()
		instance, err := e.currentLocked()
		changed := e.changed
		e.mu.Unlock()
		var unavailable *UnavailableError
		if !errors.As(err, &unavailable) {
			return instance, err
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

func (e *Engine) Restarts() uint64 {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.restarts
}

func (e *Engine) set(change func()) {
	e.mu.Lock()
	defer e.mu.Unlock()
	change()
	close(e.changed)
	e.changed = make(chan struct{})
}

func (e *Engine) supervise(ctx context.Context) {
	defer close(e.stopped)
	backoff, failures, served := e.timing.MinBackoff, 0, false
	var decayed failureCount
	var pause time.Duration
	for {
		e.mu.Lock()
		demand := e.demand
		e.mu.Unlock()
		select {
		case <-demand:
		case <-ctx.Done():
			e.set(func() { e.closed = true })
			return
		}
		instance, err := e.launch(ctx)
		if ctx.Err() != nil {
			e.set(func() { e.closed = true })
			if err == nil {
				e.finish(instance)
			}
			return
		}
		if err == nil {
			failures, served = 0, true
			park := make(chan struct{})
			e.set(func() { e.current, e.last, e.park = instance, nil, park })
			e.log.Info("engine ready", "event", "engine_ready", "pid", instance.Pid, "run", instance.Run, "sha256", e.spec.Program.SHA256())
			probing, stopProbe := context.WithCancel(ctx)
			probed := make(chan struct{})
			go func() { defer close(probed); e.probe(probing, instance) }()
			select {
			case <-instance.dead:
			case <-park:
			case <-ctx.Done():
			}
			stopProbe()
			<-probed
			if ctx.Err() != nil {
				e.set(func() { e.current, e.closed = nil, true })
				e.finish(instance)
				return
			}
			e.mu.Lock()
			if e.current != instance {
				e.mu.Unlock()
				e.finish(instance)
				e.log.Info("idle engine retired", "event", "engine_retired", "run", instance.Run)
				backoff = e.timing.MinBackoff
				continue
			}
			by, cause := instance.cause()
			err = cause
			e.current, e.last = nil, err
			e.restarts++
			close(e.changed)
			e.changed = make(chan struct{})
			e.mu.Unlock()
			if time.Since(instance.started) >= e.timing.Stable {
				backoff = e.timing.MinBackoff
			}
			pause = spread(backoff)
			e.log.Error("engine died; its requests failed", "event", "engine_died", "pid", instance.Pid,
				logline.Error(err), "killed_by", string(by), "restart_in_ms", pause.Milliseconds(), "output", instance.output.text())
			e.options.Lost(instance, err)
		} else {
			failures++
			weight := decayed.add(time.Now(), e.timing.FailureDecay)
			var permanent *PermanentError
			give := errors.As(err, &permanent) || !served && weight > float64(e.timing.MaxStartFailures)-0.5
			e.set(func() { e.last, e.broken = err, give })
			e.log.Error("engine did not start", "event", "engine_start_failed", logline.Error(err), "attempt", failures)
			if give {
				return
			}
		}
		if pause == 0 {
			pause = spread(backoff)
		}
		select {
		case <-time.After(pause):
		case <-ctx.Done():
			e.set(func() { e.closed = true })
			return
		}
		pause = 0
		backoff = min(backoff*2, e.timing.MaxBackoff)
	}
}

func (e *Engine) probe(ctx context.Context, instance *Instance) {
	if e.timing.Probe < 0 {
		return
	}
	tick := time.NewTicker(e.timing.Probe)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-instance.dead:
			return
		case <-tick.C:
		}
		instance.memory.seen()
		e.sayReplaced()
		asking, cancel := context.WithTimeout(ctx, e.timing.StallKill)
		_, err := conn.ReplyOf(instance.Node.Ask(asking, &wire.ToEngine{Msg: &wire.ToEngine_Census{Census: &wire.Census{}}}))
		expired := asking.Err() != nil && ctx.Err() == nil
		cancel()
		if err != nil && expired {
			was := doing(instance.Pid)
			e.log.Error("engine gave no sign of life; killing it", "event", "engine_stalled", "pid", instance.Pid,
				"silent_ms", e.timing.StallKill.Milliseconds(), "threads", was)
			instance.stalled.Store(&was)
			instance.Kill()
			return
		}
	}
}

func (e *Engine) finish(instance *Instance) {
	ctx, cancel := context.WithTimeout(context.Background(), e.timing.Stop)
	defer cancel()
	if err := instance.Node.Shutdown(ctx); err != nil && ctx.Err() != nil {
		e.log.Warn("the engine's connection was still busy at its stop deadline", "event", "engine_stop_unquiet",
			"pid", instance.Pid, "stop_ms", e.timing.Stop.Milliseconds(), logline.Error(err))
	}
	instance.Kill()
	<-instance.dead
}

func (e *Engine) launch(ctx context.Context) (*Instance, error) {
	ctx, cancel := context.WithTimeout(ctx, e.timing.Ready)
	defer cancel()
	instance, err := e.spawn()
	if err != nil {
		return nil, err
	}
	err = e.initialize(ctx, instance)
	if err == nil {
		err = e.options.Prepare(ctx, instance)
	}
	if err != nil {
		instance.Kill()
		<-instance.dead
		_, died := instance.cause()
		return nil, fmt.Errorf("%w (%s; output: %s)", err, died.Error(), instance.output.text())
	}
	return instance, nil
}

func (e *Engine) initialize(ctx context.Context, instance *Instance) error {
	instance.FirstWsId = wsRanges.Add(1) << 32
	reply, err := conn.ReplyOf(instance.Node.Ask(ctx, &wire.ToEngine{Msg: &wire.ToEngine_Init{Init: &wire.Init{
		ProtocolVersion: wire.ProtocolVersion, EngineId: e.spec.ID, Class: e.spec.Class.wire(),
		DataDir: e.spec.DataDir, Node: e.spec.Node, Region: e.spec.Region,
		WorkerThreads: e.spec.WorkerThreads, V8HeapLimitBytes: e.spec.HeapLimitBytes,
		HandlerBudgetMs: uint64(e.spec.HandlerBudget.Milliseconds()),
		FirstWsId:       instance.FirstWsId,
		CallerWaitsMs:   uint64(e.spec.CallerWaits.Milliseconds()),
		NobodyWaitsMs:   uint64(e.spec.NobodyWaits.Milliseconds()),
		Settings:        InitSettings(e.spec),
	}}}))
	if err != nil {
		return fmt.Errorf("Init: %w", err)
	}
	init := reply.GetInitReply()
	if init.GetProtocolVersion() != wire.ProtocolVersion || int(init.GetPid()) != instance.Pid {
		return fmt.Errorf("Init: the engine answered as protocol %d, process %d", init.GetProtocolVersion(), init.GetPid())
	}
	return nil
}

func (e *Engine) spawn() (*Instance, error) {
	e.sayReplaced()
	checked, err := e.spec.Program.verify()
	if err != nil {
		return nil, e.refused(err)
	}
	if e.spec.DataDir != "" {
		if err := os.MkdirAll(e.spec.DataDir, 0o700); err != nil {
			return nil, err
		}
	}
	pair, err := socketPair()
	if err != nil {
		return nil, fmt.Errorf("socketpair: %w", err)
	}
	ours, theirs := os.NewFile(uintptr(pair[0]), "engine"), os.NewFile(uintptr(pair[1]), "engine-peer")
	defer func() { _ = theirs.Close() }()
	socket, err := net.FileConn(ours)
	_ = ours.Close()
	if err != nil {
		return nil, err
	}
	read, write, err := os.Pipe()
	if err != nil {
		_ = socket.Close()
		return nil, err
	}
	defer func() { _ = write.Close() }()

	command := e.spec.Program.command()
	command.Env = e.traceEnv()
	command.Dir = e.spec.DataDir
	command.Stdin, command.Stdout, command.Stderr = theirs, write, write
	command.SysProcAttr = childAttributes()
	instance := &Instance{
		command: command, output: &tail{}, started: time.Now(),
		stop: make(chan struct{}), exited: make(chan struct{}), dead: make(chan struct{}),
	}
	started := make(chan error)
	go instance.run(started)
	if err := <-started; err != nil {
		_, _ = socket.Close(), read.Close()
		return nil, fmt.Errorf("start %s: %w", e.spec.Program.Path(), err)
	}
	if err := e.spec.Program.unchanged(checked); err != nil {
		instance.kill()
		<-instance.exited
		_, _ = socket.Close(), read.Close()
		return nil, e.refused(err)
	}
	e.mu.Lock()
	e.runs++
	instance.Run = e.runs
	e.mu.Unlock()
	instance.ID = fmt.Sprintf("%s/%d", e.spec.ID, instance.Run)
	instance.Pid = command.Process.Pid
	instance.memory = memoryKillsOf(instance.Pid, &e.shared.explained)
	switch above, err := killFirst(instance.Pid, e.spec.OOMScoreAdd); {
	case err != nil:
		e.log.Warn("the engine's oom_score_adj was not raised: when memory runs out, Linux may kill the node before it",
			"event", "engine_oom_score_failed", "pid", instance.Pid, "add", e.spec.OOMScoreAdd, logline.Error(err))
	case above < e.spec.OOMScoreAdd:
		e.shared.cut.Do(func() {
			e.log.Warn("the node's own oom_score_adj leaves too little room above it: when memory runs out, Linux may kill the node before an engine",
				"event", "engine_oom_score_cut", "above", above, "wanted", e.spec.OOMScoreAdd)
		})
	}

	printed := make(chan struct{})
	go func() {
		defer close(printed)
		defer func() { _ = read.Close() }()
		readLines(read, func(line string) {
			if trace.Forward(line) {
				return
			}
			instance.output.add(line)
			if e.options.Output != nil {
				e.options.Output(e.spec.ID, line)
			} else {
				e.log.Info(line, "event", "engine_output")
			}
		})
	}()
	if e.options.Trace != nil {
		socket = &traceConn{Conn: socket, emit: func(m *wire.FromEngine) { e.options.Trace(instance, m) }}
	}
	config := conn.Config[*wire.FromEngine]{
		Handle: func(ctx context.Context, m *wire.FromEngine) {
			e.options.Handle(traceInbound(ctx, instance.ID, m), instance, m)
		},
		Serve: func(ctx context.Context, r *conn.Request[*wire.FromEngine]) func() {
			return e.options.Serve(traceInbound(ctx, instance.ID, r.Message), instance, r)
		},
		Unanswered: func(m *wire.FromEngine, kind wire.ErrorKind) { e.unanswered(instance, m, kind) },
		Valid:      valid,
		Check:      func(m *wire.FromEngine) *conn.Refusal { return conn.Invalid(registry.Addressed(m)) },
		Invalid:    func(m *wire.FromEngine, why *conn.Refusal) { e.invalid(instance, m, why) },
		Streams:    registry.Streams,
		Orphan:     func(m *wire.FromEngine) { e.options.Orphan(instance, m) },
		Allowed:    e.options.Allowed,
		Ended:      func(owner conn.Owner) { e.options.Ended(instance, owner) },
		Trace:      wireTracer(instance.ID),
		Held: func(cell string, bytes int64) {
			e.log.Warn("a request too large to fit beside the others has waited its turn and now holds up the line to the engine",
				"event", "engine_line_held", "engine", instance.ID, "cell", cell, "bytes", bytes)
		},
	}
	instance.Node = conn.NewNode(socket, config)
	go func() {
		select {
		case <-instance.Node.Failed():
		case <-instance.exited:
		case <-instance.stop:
		}
		instance.kill()
		<-instance.exited
		select {
		case <-instance.Node.Failed():
		case <-time.After(time.Second):
		}
		_ = instance.Node.Close()
		<-instance.Node.Done()
		<-printed
		close(instance.dead)
	}()
	return instance, nil
}

func (i *Instance) run(started chan<- error) {
	runtime.LockOSThread()
	err := i.command.Start()
	started <- err
	if err != nil {
		runtime.UnlockOSThread()
		return
	}
	awaitExit(i.command)
	i.reaping.Lock()
	killGroup(i.command)
	i.reaped = true
	_ = i.command.Wait()
	i.reaping.Unlock()
	close(i.exited)
}

type Host struct {
	mu           sync.Mutex
	engines      map[string]*Engine
	previousRuns map[string]uint64
	closed       bool
	shared       shared
}

func New() *Host { return &Host{engines: map[string]*Engine{}, previousRuns: map[string]uint64{}} }

func (h *Host) Start(spec Spec, options Options) (*Engine, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return nil, ErrClosed
	}
	if _, taken := h.engines[spec.ID]; taken {
		return nil, fmt.Errorf("engine %s already exists", spec.ID)
	}
	engine, err := start(spec, options, h.previousRuns[spec.ID], &h.shared)
	if err != nil {
		return nil, err
	}
	h.engines[spec.ID] = engine
	return engine, nil
}

func (h *Host) Engine(id string) (*Engine, bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	engine, found := h.engines[id]
	return engine, found
}

func (h *Host) Stop(expected *Engine) bool {
	if expected == nil {
		return false
	}
	h.mu.Lock()
	id := expected.ID()
	if h.engines[id] != expected {
		h.mu.Unlock()
		return false
	}
	expected.cancel()
	h.mu.Unlock()
	<-expected.stopped
	h.mu.Lock()
	if h.engines[id] == expected {
		h.previousRuns[id] = expected.runs
		delete(h.engines, id)
	}
	h.mu.Unlock()
	return true
}

func (h *Host) Close() {
	h.mu.Lock()
	h.closed = true
	engines := make([]*Engine, 0, len(h.engines))
	for _, engine := range h.engines {
		engine.cancel()
		engines = append(engines, engine)
	}
	h.mu.Unlock()
	for _, engine := range engines {
		h.Stop(engine)
	}
}

func spread(backoff time.Duration) time.Duration {
	if backoff <= 1 {
		return backoff
	}
	return backoff + rand.N(backoff/2)
}

type failureCount struct {
	weight float64
	at     time.Time
}

func (f *failureCount) add(now time.Time, decay time.Duration) float64 {
	if !f.at.IsZero() && decay > 0 {
		f.weight *= math.Exp2(-float64(now.Sub(f.at)) / float64(decay))
	}
	f.weight++
	f.at = now
	return f.weight
}

func (e *Engine) refused(err error) error {
	var mismatch *MismatchError
	var changed *ChangedError
	switch {
	case errors.As(err, &mismatch):
		e.log.Error("the engine program is not the one this node was started with; it is not started",
			"event", "engine_program_mismatch", "program", mismatch.Path, "want_sha256", mismatch.Want, "sha256", mismatch.Got)
	case errors.As(err, &changed):
		e.log.Error("the engine program changed while it was checked; it is not started",
			"event", "engine_program_mismatch", "program", changed.Path, "want_sha256", e.spec.Program.SHA256())
	}
	return err
}

func (e *Engine) sayReplaced() {
	if now := e.spec.Program.renamed(); now != "" {
		e.log.Warn("the engine file was replaced; the node's engines go on from the one it was started with, until the node is restarted",
			"event", "engine_program_replaced", "program", e.spec.Program.Path(), "its_name_leads_to", now, "running_sha256", e.spec.Program.SHA256())
	}
}
