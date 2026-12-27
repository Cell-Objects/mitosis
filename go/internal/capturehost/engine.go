package capturehost

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"

	"github.com/Cell-Objects/mitosis-go/go/internal/capturehost/paged"
	"github.com/Cell-Objects/mitosis-go/go/internal/engine/conn"
	"github.com/Cell-Objects/mitosis-go/go/internal/engine/wire"
	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/parts"
	"github.com/Cell-Objects/mitosis-go/go/internal/replica/replicator"

	"github.com/superfly/ltx"
)

type Link interface {
	AskThen(ctx context.Context, m *wire.ToEngine, done func(conn.Outcome[*wire.FromEngine])) (op uint64, err error)
	Failed() <-chan struct{}
}

type Signer interface {
	PresignGet(ctx context.Context, key string) (url string, expiresAtMs int64, err error)
}

var errClosed = errors.New("the capture host is closed")

const DefaultCaptureCommands = 4

type Options struct {
	Link            Link                            `required:"the connection to the engine that holds the databases"`
	Objects         paged.Reader                    `optional:"the engine's page faults are refused: paging is off (CELLOBJECTS_LTX_PAGED)"`
	Signer          Signer                          `optional:"the engine gets no address of its own and reads pages through this node"`
	Hydrated        func(cell string, epoch uint64) `required:"hears that a paged cell's file is whole, so that it may be kept"`
	CaptureCommands int
	Log             *slog.Logger
}

type key struct {
	cell  string
	epoch uint64
}

func (k key) String() string { return fmt.Sprintf("%s@e%d", k.cell, k.epoch) }

type slot struct {
	sem  chan struct{}
	refs int
}

type opened struct {
	vfs   string
	alarm *wire.AlarmSnapshot
}

type Host struct {
	link     Link
	pages    *paged.Server
	signer   Signer
	hydrated func(cell string, epoch uint64)
	log      *slog.Logger
	max      int

	ctx    context.Context
	cancel context.CancelFunc
	work   sync.WaitGroup
	kick   chan struct{}

	mu       sync.Mutex
	stopped  bool
	slots    map[key]*slot
	open     map[key]*opened
	vfs      map[string]key
	queue    []*item
	flying   map[key]*item
	commands int
}

var _ replicator.Engine = (*Host)(nil)

func New(o Options) *Host {
	parts.Must(o)
	h := &Host{
		link: o.Link, signer: o.Signer, hydrated: o.Hydrated, log: o.Log, max: o.CaptureCommands,
		kick: make(chan struct{}, 1), slots: map[key]*slot{}, open: map[key]*opened{}, vfs: map[string]key{},
		flying: map[key]*item{},
	}
	if o.Objects != nil {
		h.pages = paged.New(o.Objects, 0, 0)
	}
	if h.log == nil {
		h.log = slog.Default()
	}
	if h.max <= 0 {
		h.max = DefaultCaptureCommands
	}
	h.ctx, h.cancel = context.WithCancel(context.Background())
	h.work.Go(h.pump)
	return h
}

func (h *Host) Stop() {
	h.cancel()
	h.work.Wait()
}

func (h *Host) Lost() <-chan struct{} { return h.link.Failed() }

func isClosed(c <-chan struct{}) bool {
	select {
	case <-c:
		return true
	default:
		return false
	}
}

func (h *Host) unanswered(op string, k fmt.Stringer, err error) error {
	if isClosed(h.link.Failed()) && !errors.Is(err, replicator.ErrEngineLost) {
		return fmt.Errorf("%s %s: %w: %w: %w", op, k, replicator.ErrUnanswered, replicator.ErrEngineLost, err)
	}
	return fmt.Errorf("%s %s: %w: %w", op, k, replicator.ErrUnanswered, err)
}

func refused(op string, k fmt.Stringer, e *wire.Error) error {
	if e == nil {
		return nil
	}
	return fmt.Errorf("%s %s: %w", op, k, conn.ErrorOf(e))
}

type unreadable struct{ error }

func (e unreadable) Unwrap() error        { return e.error }
func (e unreadable) Is(target error) bool { return target == replicator.ErrRefused }

var passing = []string{
	"no space left on device", "disk quota exceeded", "enospc", "edquot", "database or disk is full",
	"is locked", "sqlite_busy",
}

func passes(refusal *wire.Error) bool {
	said := strings.ToLower(refusal.GetMessage())
	return refusal.GetKind() == wire.ErrorKind_ERROR_KIND_NOT_FOUND ||
		slices.ContainsFunc(passing, func(words string) bool { return strings.Contains(said, words) })
}

func kindOf(e *wire.Error) wire.ErrorKind { return e.GetKind() }

func (h *Host) enter(ctx context.Context, k key) (release func(), err error) {
	h.mu.Lock()
	s := h.slots[k]
	if s == nil {
		s = &slot{sem: make(chan struct{}, 1)}
		h.slots[k] = s
	}
	s.refs++
	h.mu.Unlock()
	leave := func() {
		h.mu.Lock()
		defer h.mu.Unlock()
		if s.refs--; s.refs == 0 {
			delete(h.slots, k)
		}
	}
	if err := ctx.Err(); err != nil {
		leave()
		return nil, context.Cause(ctx)
	}
	select {
	case s.sem <- struct{}{}:
	case <-ctx.Done():
		leave()
		return nil, context.Cause(ctx)
	}
	var once sync.Once
	return func() {
		once.Do(func() {
			<-s.sem
			leave()
		})
	}, nil
}

func (h *Host) exchange(ctx context.Context, op string, k fmt.Stringer, m *wire.ToEngine, release func()) (*wire.FromEngine, error) {
	type result struct {
		reply *wire.FromEngine
		err   error
	}
	done := make(chan result, 1)
	_, err := h.link.AskThen(ctx, m, func(o conn.Outcome[*wire.FromEngine]) {
		release()
		reply, err := conn.SaidOf(o)
		done <- result{reply, err}
	})
	if err != nil {
		release()
		return nil, h.unanswered(op, k, err)
	}
	var r result
	select {
	case r = <-done:
	case <-ctx.Done():
		select {
		case r = <-done:
		default:
			return nil, h.unanswered(op, k, context.Cause(ctx))
		}
	}
	if r.err != nil {
		return nil, h.unanswered(op, k, r.err)
	}
	return r.reply, nil
}

func (h *Host) ask(ctx context.Context, op string, k key, msg func(*wire.ToEngine)) (*wire.FromEngine, error) {
	release, err := h.enter(ctx, k)
	if err != nil {
		return nil, h.unanswered(op, k, err)
	}
	m := &wire.ToEngine{Cell: k.cell, Epoch: k.epoch}
	msg(m)
	return h.exchange(ctx, op, k, m, release)
}

func posOf(p *wire.LtxPos) ltx.Pos {
	return ltx.Pos{TXID: ltx.TXID(p.GetTxid()), PostApplyChecksum: ltx.Checksum(p.GetPostApplyChecksum())}
}

func (h *Host) OpenCapture(ctx context.Context, open replicator.OpenCapture) (replicator.Opened, error) {
	const op = "open capture"
	k := key{open.Cell, open.Epoch}
	request := &wire.OpenCapture{Path: open.Path, TruncateThresholdPages: &open.TruncatePages}
	if open.VFS != "" {
		request.Vfs = &open.VFS
		h.mu.Lock()
		h.vfs[open.VFS] = k
		h.mu.Unlock()
	}
	if next := open.Continue; next != nil {
		request.Continuation = &wire.Continuation{Txid: uint64(next.TXID), Commit: next.Commit, SourceEpoch: next.Source}
	}
	reply, err := h.ask(ctx, op, k, func(m *wire.ToEngine) { m.Msg = &wire.ToEngine_OpenCapture{OpenCapture: request} })
	if err != nil {
		return replicator.Opened{}, err
	}
	answer := reply.GetOpenCaptureReply()
	if err := refused(op, k, answer.GetError()); err != nil {
		h.mu.Lock()
		if open.VFS != "" && h.vfs[open.VFS] == k {
			delete(h.vfs, open.VFS)
		}
		h.mu.Unlock()
		return replicator.Opened{}, err
	}
	h.mu.Lock()
	h.open[k] = &opened{vfs: open.VFS, alarm: answer.GetPersistedAlarm()}
	h.mu.Unlock()
	if !answer.GetKnown() {
		return replicator.Opened{}, nil
	}
	return replicator.Opened{Pos: posOf(answer.GetSeedPos()), Known: true}, nil
}

func (h *Host) PersistedAlarm(cell string, epoch uint64) (*wire.AlarmSnapshot, bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	o := h.open[key{cell, epoch}]
	if o == nil || o.alarm == nil {
		return nil, false
	}
	alarm := o.alarm
	o.alarm = nil
	return alarm, true
}

func (h *Host) Checkpoint(ctx context.Context, cell string, epoch uint64, mode replicator.CheckpointMode) (replicator.CheckpointResult, error) {
	const op = "checkpoint"
	k := key{cell, epoch}
	var wireMode wire.CheckpointMode
	switch mode {
	case replicator.CheckpointPassive:
		wireMode = wire.CheckpointMode_CHECKPOINT_MODE_PASSIVE
	case replicator.CheckpointFull:
		wireMode = wire.CheckpointMode_CHECKPOINT_MODE_FULL
	case replicator.CheckpointRestart:
		wireMode = wire.CheckpointMode_CHECKPOINT_MODE_RESTART
	case replicator.CheckpointTruncate:
		wireMode = wire.CheckpointMode_CHECKPOINT_MODE_TRUNCATE
	default:
		return replicator.CheckpointResult{}, fmt.Errorf("%s %s: no checkpoint mode %d", op, k, mode)
	}
	reply, err := h.ask(ctx, op, k, func(m *wire.ToEngine) {
		m.Msg = &wire.ToEngine_Checkpoint{Checkpoint: &wire.Checkpoint{Mode: wireMode}}
	})
	if err != nil {
		return replicator.CheckpointResult{}, err
	}
	answer := reply.GetCheckpointReply()
	if err := refused(op, k, answer.GetError()); err != nil {
		return replicator.CheckpointResult{}, err
	}
	return replicator.CheckpointResult{
		Busy: answer.GetBusy(), WALFrames: answer.GetWalFrames(), Completed: answer.GetCheckpointedFrames(),
	}, nil
}

func (h *Host) Compare(ctx context.Context, cell string, epoch uint64) (replicator.Compared, error) {
	const op = "compare"
	k := key{cell, epoch}
	reply, err := h.ask(ctx, op, k, func(m *wire.ToEngine) { m.Msg = &wire.ToEngine_Compare{Compare: &wire.Compare{}} })
	if err != nil {
		return replicator.Compared{}, err
	}
	answer := reply.GetCompareReply()
	if err := refused(op, k, answer.GetError()); err != nil {
		return replicator.Compared{}, err
	}
	return replicator.Compared{Pages: int(answer.GetPages()), Skipped: answer.GetSkipped()}, nil
}

func (h *Host) Close(ctx context.Context, cell string, epoch uint64) (replicator.Closed, error) {
	const op = "close capture"
	k := key{cell, epoch}
	reply, err := h.ask(ctx, op, k, func(m *wire.ToEngine) {
		m.Msg = &wire.ToEngine_CloseCapture{CloseCapture: &wire.CloseCapture{}}
	})
	if err != nil {
		return replicator.Closed{}, err
	}
	answer := reply.GetCloseCaptureReply()
	if kindOf(answer.GetError()) == wire.ErrorKind_ERROR_KIND_INVALID_ARGUMENT {
		return replicator.Closed{}, h.unanswered(op, k, fmt.Errorf("%w: %w", replicator.ErrStillOpen, conn.ErrorOf(answer.GetError())))
	}
	h.forget(k)
	if answer.GetError() != nil && kindOf(answer.GetError()) == wire.ErrorKind_ERROR_KIND_NOT_FOUND {
		return replicator.Closed{}, nil
	}
	if err := refused(op, k, answer.GetError()); err != nil {
		return replicator.Closed{}, err
	}
	if !answer.GetKnown() {
		return replicator.Closed{}, nil
	}
	pos := posOf(answer.GetPos())
	return replicator.Closed{TXID: pos.TXID, Sum: pos.PostApplyChecksum, Known: true}, nil
}

func (h *Host) forget(k key) {
	h.mu.Lock()
	o := h.open[k]
	delete(h.open, k)
	var vfs string
	if o != nil && o.vfs != "" && h.vfs[o.vfs] == k {
		vfs = o.vfs
		delete(h.vfs, vfs)
	}
	h.mu.Unlock()
	if vfs != "" && h.pages != nil {
		h.pages.Drop(vfs)
	}
}

type vfsName string

func (v vfsName) String() string { return string(v) }

func (h *Host) RegisterPaged(ctx context.Context, registration replicator.Paged) error {
	const op = "register paged"
	name := vfsName(registration.VFS)
	request := &wire.RegisterPaged{
		Vfs: registration.VFS, Path: registration.Path, PageSize: registration.PageSize, Commit: registration.Commit,
		HydrateBytesPerSecond: registration.HydrateBytesPerSecond,
		Objects:               make([]*wire.PagedObject, len(registration.Objects)),
		PageMap:               make([]*wire.PageRun, len(registration.Runs)),
	}
	for i, object := range registration.Objects {
		request.Objects[i] = &wire.PagedObject{}
		if h.signer == nil {
			continue
		}
		url, expires, err := h.signer.PresignGet(ctx, object)
		if err != nil {
			return fmt.Errorf("%s %s: sign %s: %w", op, name, object, err)
		}
		request.Objects[i] = &wire.PagedObject{PresignedUrl: url, ExpiresAtMs: expires}
	}
	for i, run := range registration.Runs {
		if run.Object < 0 || run.Object >= len(registration.Objects) {
			return fmt.Errorf("%s %s: run %d names object %d of %d", op, name, i, run.Object, len(registration.Objects))
		}
		request.PageMap[i] = &wire.PageRun{
			FirstPage: run.FirstPage, PageCount: run.Count, Object: uint32(run.Object), Offset: run.Offset, Len: run.Len,
		}
	}
	if h.pages != nil {
		h.pages.Register(registration.VFS, registration.Objects)
	}
	reply, err := h.exchange(ctx, op, name, &wire.ToEngine{Msg: &wire.ToEngine_RegisterPaged{RegisterPaged: request}}, func() {})
	if err != nil {
		return err
	}
	if err := refused(op, name, reply.GetRegisterPagedReply().GetError()); err != nil {
		if h.pages != nil {
			h.pages.Drop(registration.VFS)
		}
		return err
	}
	return nil
}

func (h *Host) UnregisterPaged(ctx context.Context, vfs string) error {
	const op = "unregister paged"
	name := vfsName(vfs)
	m := &wire.ToEngine{Msg: &wire.ToEngine_UnregisterPaged{UnregisterPaged: &wire.UnregisterPaged{Vfs: vfs}}}
	reply, err := h.exchange(ctx, op, name, m, func() {})
	if err != nil {
		return err
	}
	refusal := reply.GetUnregisterPagedReply().GetError()
	if kindOf(refusal) == wire.ErrorKind_ERROR_KIND_INVALID_ARGUMENT {
		return refused(op, name, refusal)
	}
	h.mu.Lock()
	delete(h.vfs, vfs)
	h.mu.Unlock()
	if h.pages != nil {
		h.pages.Drop(vfs)
	}
	return refused(op, name, refusal)
}

func (h *Host) pagedFilled(vfs string) {
	h.mu.Lock()
	k, ok := h.vfs[vfs]
	h.mu.Unlock()
	if !ok {
		h.log.Debug("a fill of no paged cell", "vfs", vfs)
		return
	}
	if h.hydrated != nil {
		h.hydrated(k.cell, k.epoch)
	}
}

func (h *Host) Handle(ctx context.Context, m *wire.FromEngine) bool {
	if done := m.GetCaptureDone(); done != nil {
		h.captureDone(key{m.GetCell(), m.GetEpoch()}, done)
		return true
	}
	if filled := m.GetPagedFilled(); filled != nil {
		h.pagedFilled(filled.GetVfs())
		return true
	}
	return false
}

func (h *Host) Serve(ctx context.Context, r *conn.Request[*wire.FromEngine]) (work func()) {
	request := r.Message.GetPageRunRequest()
	if request == nil {
		return nil
	}
	return func() {
		h.mu.Lock()
		stopped := h.stopped
		if !stopped {
			h.work.Add(1)
		}
		h.mu.Unlock()
		if stopped {
			_ = r.Refuse(wire.ErrorKind_ERROR_KIND_SHUTTING_DOWN, "the node stopped serving this engine's page runs")
			return
		}
		defer h.work.Done()
		h.pageRuns(ctx, r, request)
	}
}

func (h *Host) pageRuns(ctx context.Context, r *conn.Request[*wire.FromEngine], request *wire.PageRunRequest) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(h.ctx, cancel)
	defer stop()
	reply := &wire.PageRunReply{Error: &wire.Error{
		Kind: wire.ErrorKind_ERROR_KIND_UNSUPPORTED, Message: "this node serves no page runs",
	}}
	if h.pages != nil {
		reply = h.pages.Read(ctx, request)
	}
	err := r.Reply(&wire.ToEngine{Msg: &wire.ToEngine_PageRunReply{PageRunReply: reply}})
	if err != nil && h.ctx.Err() == nil && !isClosed(h.link.Failed()) && !errors.Is(err, conn.ErrNoRequest) {
		h.log.Warn("answer a page run request", "vfs", request.GetVfs(), logline.Error(err))
	}
}
