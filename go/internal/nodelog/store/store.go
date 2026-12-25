package store

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"math"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
	"github.com/Cell-Objects/mitosis-go/go/internal/logtier"
	"github.com/Cell-Objects/mitosis-go/go/internal/nodelog/wire"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/decode"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
	"github.com/Cell-Objects/mitosis-go/go/internal/testhooks"
	"github.com/Cell-Objects/mitosis-go/go/internal/trace"
)

type RecordSource interface {
	ReadRecord(ctx context.Context, session string) outcome.Read[logtier.LogRecord]
}

type Store struct {
	dataRoot string
	root     string
	fs       FS
	records  RecordSource
	node     string
	log      *slog.Logger

	mu     sync.Mutex
	loaded map[string]loadedState
	guards map[string]*sync.Mutex
	synced map[string]bool
	warned map[string]time.Time
}

const warnEvery = time.Minute

func (s *Store) due(key string) bool {
	now := time.Now()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.warned == nil || len(s.warned) > 1024 {
		s.warned = map[string]time.Time{}
	}
	if last, ok := s.warned[key]; ok && now.Sub(last) < warnEvery {
		return false
	}
	s.warned[key] = now
	return true
}

func (s *Store) reportUnloadable(leader, path, trouble string, err error) {
	if !s.due("unloadable " + leader) {
		return
	}
	s.log.Error("a log fragment's state file "+trouble,
		"event", "follower_state_unreadable", "leader", leader, "path", path, "directory", filepath.Dir(path),
		logline.Error(err))
}

func New(dataRoot string, fs FS, records RecordSource, node string, log *slog.Logger) *Store {
	if log == nil {
		log = slog.Default()
	}
	dataRoot = filepath.Clean(dataRoot)
	return &Store{
		dataRoot: dataRoot,
		root:     filepath.Join(dataRoot, "peerlog"),
		fs:       fs,
		records:  records,
		node:     node,
		log:      log,
		loaded:   map[string]loadedState{},
		guards:   map[string]*sync.Mutex{},
		synced:   map[string]bool{},
	}
}

func (s *Store) dir(leader string) string { return filepath.Join(s.root, leader) }

func (s *Store) guard(leader string) *sync.Mutex {
	s.mu.Lock()
	defer s.mu.Unlock()
	guard := s.guards[leader]
	if guard == nil {
		guard = &sync.Mutex{}
		s.guards[leader] = guard
	}
	return guard
}

func (s *Store) syncLeaderDirectory(leader, dir string) error {
	s.mu.Lock()
	first := !s.synced[leader]
	s.synced[leader] = true
	s.mu.Unlock()
	if !first {
		return s.fs.SyncAll(dir)
	}
	err := s.syncChain(dir)
	if err != nil {
		s.mu.Lock()
		delete(s.synced, leader)
		s.mu.Unlock()
	}
	return err
}

func (s *Store) syncChain(leaf string) error {
	for dir := leaf; ; dir = filepath.Dir(dir) {
		if err := s.fs.SyncAll(dir); err != nil {
			return err
		}
		if dir == s.dataRoot {
			return nil
		}
		if dir == filepath.Dir(dir) {
			return fmt.Errorf("follower directory %s is outside data root %s", leaf, s.dataRoot)
		}
	}
}

func (s *Store) FollowedSessions() []string {
	scan, found, err := outcome.Get(s.scanFollowedSessions())
	if err != nil {
		return []string{}
	}
	if !found {
		return []string{}
	}
	return scan.Sessions
}

type followedScan struct {
	Sessions []string
	Omitted  []string
}

func (s *Store) scanFollowedSessions() outcome.Read[followedScan] {
	var omitted []string
	sessions := []string{}
	unreadable := func(path string, err error) {
		if err := outcome.Removed(err); err != nil {
			omitted = append(omitted, path)
			if !s.due("sessions " + path) {
				return
			}
			s.log.Warn("the sessions this node follows could not all be listed; those left out are not collected",
				"event", "follower_sessions_unreadable", "path", path, logline.Error(err))
		}
	}
	hasState := func(dir string) bool {
		path := filepath.Join(dir, stateFile)
		isFile, found, err := outcome.Get(s.fs.IsFile(path))
		if err != nil {
			unreadable(path, err)
			return false
		}
		return found && isFile
	}
	nodes, found, err := outcome.Get(outcome.File(s.fs.ReadDir(s.root)))
	if err != nil {
		unreadable(s.root, err)
		return outcome.Failed[followedScan]{Err: err}
	}
	if !found {
		return outcome.Absent[followedScan]{}
	}
	for _, node := range nodes {
		if !node.IsDir || !utf8.ValidString(node.Name) {
			continue
		}
		nodeDir := filepath.Join(s.root, node.Name)
		if hasState(nodeDir) {
			sessions = append(sessions, node.Name)
		}
		generations, err := s.fs.ReadDir(nodeDir)
		if err != nil {
			unreadable(nodeDir, err)
			continue
		}
		for _, generation := range generations {
			if generation.IsDir && utf8.ValidString(generation.Name) &&
				hasState(filepath.Join(nodeDir, generation.Name)) {
				sessions = append(sessions, node.Name+"/"+generation.Name)
			}
		}
	}
	slices.Sort(sessions)
	return outcome.Found[followedScan]{Value: followedScan{Sessions: slices.Compact(sessions), Omitted: omitted}}
}

func (s *Store) Load(leader string) (wire.FollowerState, error) {
	s.mu.Lock()
	loaded, ok := s.loaded[leader]
	s.mu.Unlock()
	if ok {
		return loaded.state, nil
	}
	var seed wire.FollowerState
	path := filepath.Join(s.dir(leader), stateFile)
	switch read := outcome.File(s.fs.ReadFile(path)).(type) {
	case outcome.Found[[]byte]:
		type plain wire.FollowerState
		if err := decode.Into(read.Value, (*plain)(&seed), decode.Closed); err != nil {
			err = fmt.Errorf(wire.UndecodableState+"%s: %w", leader, err)
			traceDecision(context.Background(), "nodelog.store.load", leader, 0, "state_undecodable", trace.Outcome("failed"), trace.Err(err))
			s.reportUnloadable(leader, path, "does not decode; this node refuses that session's appends, seal and tail. "+
				"Repair the file. Moving its directory out of peerlog/ instead gives up the acknowledged writes held only "+
				"there: this node then holds nothing of that session, and a recovery can declare them lost", err)
			return wire.FollowerState{}, err
		}
	case outcome.Absent[[]byte]:
		traceDecision(context.Background(), "nodelog.store.load", leader, 0, "no state file: an empty fragment", trace.Outcome("absent"))
	case outcome.Failed[[]byte]:
		err := fmt.Errorf("read follower state for %s: %w", leader, read.Err)
		traceDecision(context.Background(), "nodelog.store.load", leader, 0, "state_unreadable", trace.Outcome("failed"), trace.Err(err))
		s.reportUnloadable(leader, path, "does not read; this node refuses that session's appends, seal and tail until it "+
			"does. Look at this node's disk and at the file's permissions, and leave the directory where it is: the "+
			"acknowledged writes in it may be whole", err)
		return wire.FollowerState{}, err
	}
	scan, err := s.scanBatches(leader)
	if err != nil {
		return wire.FollowerState{}, err
	}
	state := recoverState(seed, scan.batches)
	s.mu.Lock()
	s.loaded[leader] = loadedState{state: state, gap: scan.recoveryGap(state)}
	s.mu.Unlock()
	return state, nil
}

func (s *Store) cacheState(leader string, state wire.FollowerState) {
	s.mu.Lock()
	defer s.mu.Unlock()
	gap := s.loaded[leader].gap
	if gap != nil && (gap.fragmentEpoch != state.FragmentEpoch || !gap.unknown && state.End >= gap.suspectEnd) {
		gap = nil
	}
	s.loaded[leader] = loadedState{state: state, gap: gap}
}

func (s *Store) recoveredRangeComplete(leader string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.loaded[leader].gap == nil
}

type persistTiming struct {
	write, fsync, rename, directory time.Duration
}

func timed(spent *time.Duration, step func() error) error {
	started := time.Now()
	err := step()
	*spent += time.Since(started)
	return err
}

func (s *Store) Persist(leader string, state wire.FollowerState) error {
	_, err := s.persist(leader, state)
	return err
}

func (s *Store) persist(leader string, state wire.FollowerState) (persistTiming, error) {
	var spent persistTiming
	dir := s.dir(leader)
	if err := s.fs.MkdirAll(dir); err != nil {
		return persistTiming{}, err
	}
	path, tmp := filepath.Join(dir, stateFile), filepath.Join(dir, stateTmpFile)
	data, err := json.Marshal(state)
	if err != nil {
		return persistTiming{}, err
	}
	if err := timed(&spent.write, func() error { return s.fs.WriteFile(tmp, data) }); err != nil {
		return persistTiming{}, err
	}
	if err := timed(&spent.fsync, func() error { return s.fs.SyncAll(tmp) }); err != nil {
		return persistTiming{}, err
	}
	if err := timed(&spent.rename, func() error { return s.fs.Rename(tmp, path) }); err != nil {
		return persistTiming{}, err
	}
	if err := timed(&spent.directory, func() error { return s.syncLeaderDirectory(leader, dir) }); err != nil {
		return persistTiming{}, err
	}
	s.cacheState(leader, state)
	return spent, nil
}

func (s *Store) adopt(ctx context.Context, leader string, epoch, firstSeq uint64) bool {
	if s.records == nil {
		return false
	}
	record, found, err := outcome.Get(s.records.ReadRecord(ctx, leader))
	if err != nil || !found {
		return false
	}
	state, err := s.Load(leader)
	if err != nil {
		return false
	}
	if record.Epoch != epoch || record.State != logtier.LogStateOpen || !record.Ensemble.Has(s.node) ||
		state.SealedTo >= epoch || firstSeq != 1 {
		return false
	}
	if err := s.removeThrough(leader, math.MaxUint64); err != nil {
		s.log.Warn("fragment adoption could not remove the old files", "leader", leader, "epoch", epoch, logline.Error(err))
		return false
	}
	testhooks.Pause("adopt.wiped", "", func() string { return fmt.Sprintf("leader=%s log_epoch=%d", leader, epoch) })
	return s.Persist(leader, wire.FollowerState{
		FragmentEpoch: epoch,
		Base:          firstSeq - 1,
		End:           firstSeq - 1,
		SealedTo:      state.SealedTo,
	}) == nil
}

func (s *Store) removeThrough(leader string, seq uint64) error {
	dir := s.dir(leader)
	items, err := s.readDir(dir)
	if err != nil {
		return err
	}
	for _, item := range items {
		if !utf8.ValidString(item.Name) || !coveredBy(item.Name, seq) {
			continue
		}
		if err := s.fs.RemoveFile(filepath.Join(dir, item.Name)); err != nil {
			return err
		}
	}
	return nil
}

func coveredBy(name string, seq uint64) bool {
	_, last, ok := batchRange(name, batchSuffix)
	return ok && last <= seq
}

func refusals(count int, state wire.FollowerState) []wire.AppendResp {
	out := make([]wire.AppendResp, count)
	for at := range out {
		out[at] = wire.AppendResp{End: state.End, Epoch: state.FragmentEpoch}
	}
	return out
}

func (s *Store) Append(ctx context.Context, req wire.AppendReq) wire.AppendResp {
	return s.AppendBatch(ctx, wire.NewAppendBatch(req))[0]
}

func (s *Store) AppendBatch(ctx context.Context, batch *wire.AppendBatch) (out []wire.AppendResp) {
	handled := time.Now()
	frames := batch.Frames()
	leader, epoch := frames[0].Leader, frames[0].Epoch
	var guardWait time.Duration
	var entrySpent, stateSpent persistTiming
	if trace.NodeLog.On() {
		defer func() {
			traceStore(ctx, "nodelog.store.append", leader, epoch, summarizeFrames(frames), out, nil, handled,
				slog.Int("frames", len(frames)), slog.Int("entries", batch.EntryCount()),
				slog.Int64("guard_us", guardWait.Microseconds()), slog.Int64("entry_write_us", entrySpent.write.Microseconds()),
				slog.Int64("entry_fsync_us", entrySpent.fsync.Microseconds()), slog.Int64("entry_directory_us", entrySpent.directory.Microseconds()))
		}()
	}
	testhooks.PauseCells("follower.received", func() []string { return frameCells(frames) }, func() string {
		return fmt.Sprintf("leader=%s log_epoch=%d", leader, epoch)
	})
	guard := s.guard(leader)
	guard.Lock()
	defer guard.Unlock()
	guardWait = time.Since(handled)

	state, err := s.Load(leader)
	if err != nil {
		if s.due("append " + leader) {
			s.log.Warn("append could not recover the follower state", "leader", leader, logline.Error(err))
		}
		traceDecision(ctx, "nodelog.store.append.refused", leader, epoch, "state unreadable", trace.Err(err))
		return refusals(len(frames), wire.FollowerState{})
	}
	if state.FragmentEpoch != epoch {
		if batch.EntryCount() == 0 {
			traceDecision(ctx, "nodelog.store.append.refused", leader, epoch, "idle probe at an epoch not held",
				slog.Uint64("held_epoch", state.FragmentEpoch))
			return refusals(len(frames), state)
		}
		if !s.adopt(ctx, leader, epoch, firstEntrySeq(frames)) {
			s.log.Warn("append refused: fragment adoption failed against the record",
				"leader", leader, "epoch", epoch, "held_epoch", state.FragmentEpoch, "sealed_to", state.SealedTo)
			traceDecision(ctx, "nodelog.store.append.refused", leader, epoch, "adoption failed against the record",
				slog.Uint64("held_epoch", state.FragmentEpoch), slog.Uint64("sealed_to", state.SealedTo))
			return refusals(len(frames), state)
		}
		adopted, err := s.Load(leader)
		if err != nil {
			traceDecision(ctx, "nodelog.store.append.refused", leader, epoch, "state unreadable after adoption", trace.Err(err))
			return refusals(len(frames), state)
		}
		traceDecision(ctx, "nodelog.store.adopt", leader, epoch, "first append of a new fragment epoch",
			slog.Any("from", state), slog.Any("to", adopted))
		state = adopted
	}
	dir := s.dir(leader)
	if s.fs.MkdirAll(dir) != nil {
		return refusals(len(frames), state)
	}

	started := time.Now()
	accepted, next := s.accept(leader, epoch, state, frames)
	commitErr := s.commitBatch(leader, dir, next, accepted, &entrySpent)
	if commitErr == nil && len(accepted) > 0 {
		testhooks.PauseCells("follower.fsynced", func() []string { return frameCells(frames) }, func() string {
			return fmt.Sprintf("leader=%s log_epoch=%d end=%d", leader, epoch, next.End)
		})
	}
	handleTime, persistTime := time.Since(handled), time.Since(started)

	stateStarted := time.Now()
	switch {
	case commitErr != nil:
	case len(accepted) > 0:
		s.cacheState(leader, next)
		_ = s.removeThrough(leader, next.Base)
	case next != state:
		stateSpent, commitErr = s.persist(leader, next)
	}
	s.log.Info("follower persisted an append batch",
		"event", "log_append_serve",
		"leader", leader,
		"frames", len(frames),
		"entries", batch.EntryCount(),
		"guard_ms", guardWait.Milliseconds(),
		"handle_ms", handleTime.Milliseconds(),
		"persist_ms", persistTime.Milliseconds(),
		"state_ms", time.Since(stateStarted).Milliseconds(),
		"entry_write_us", entrySpent.write.Microseconds(),
		"entry_fsync_us", entrySpent.fsync.Microseconds(),
		"entry_directory_us", entrySpent.directory.Microseconds(),
		"state_write_us", stateSpent.write.Microseconds(),
		"state_fsync_us", stateSpent.fsync.Microseconds(),
		"state_rename_us", stateSpent.rename.Microseconds(),
		"state_directory_us", stateSpent.directory.Microseconds())
	if commitErr != nil {
		traceDecision(ctx, "nodelog.store.append.refused", leader, epoch, "commit failed", trace.Err(commitErr))
		return refusals(len(frames), state)
	}

	answers := make([]wire.AppendResp, len(frames))
	for at, frame := range frames {
		last := next.End
		if n := len(frame.Entries); n > 0 {
			last = frame.Entries[n-1].Seq
		}
		answers[at] = wire.AppendResp{OK: next.End >= last, End: next.End, Epoch: next.FragmentEpoch}
	}
	return answers
}

func frameCells(frames []wire.AppendReq) []string {
	var cells []string
	for at := range frames {
		for _, entry := range frames[at].Entries {
			cells = append(cells, entry.Cell)
		}
	}
	return cells
}

func firstEntrySeq(frames []wire.AppendReq) uint64 {
	for at := range frames {
		if len(frames[at].Entries) > 0 {
			return frames[at].Entries[0].Seq
		}
	}
	return 0
}

func (s *Store) accept(leader string, epoch uint64, state wire.FollowerState, frames []wire.AppendReq) ([]wire.Entry, wire.FollowerState) {
	log := followerLog(state)
	var accepted []wire.Entry
	var truncateTo uint64
	for at := range frames {
		truncateTo = max(truncateTo, frames[at].TruncateTo)
	}
accept:
	for _, frame := range frames {
		if n := len(frame.Entries); n == 0 || frame.Entries[n-1].Seq <= log.End {
			continue
		}
		for _, entry := range frame.Entries {
			if !log.AcceptAppend(epoch, entry.Seq) {
				s.log.Warn("append refused: seal or contiguity", "leader", leader, "epoch", epoch,
					"seq", entry.Seq, "end", log.End, "sealed_to", log.SealedTo)
				traceDecision(context.Background(), "nodelog.store.append.refused", leader, epoch, "seal or contiguity",
					slog.Uint64("seq", entry.Seq), slog.Uint64("end", log.End), slog.Uint64("sealed_to", log.SealedTo),
					slog.Int("accepted_before", len(accepted)))
				break accept
			}
			accepted = append(accepted, entry)
		}
	}
	if len(accepted) > 0 {
		truncateTo = min(truncateTo, max(accepted[0].Seq, 1)-1)
	}
	if truncateTo > 0 {
		log.Truncate(min(truncateTo, log.End))
	}
	return accepted, wire.FollowerState{
		FragmentEpoch: log.FragmentEpoch,
		Base:          log.Base,
		End:           log.End,
		SealedTo:      log.SealedTo,
	}
}

func (s *Store) commitBatch(leader, dir string, state wire.FollowerState, accepted []wire.Entry, spent *persistTiming) error {
	if len(accepted) == 0 {
		return nil
	}
	name := fmt.Sprintf("%d-%d%s", accepted[0].Seq, accepted[len(accepted)-1].Seq, batchSuffix)
	path := filepath.Join(dir, name)
	data := wire.EncodeCommittedBatch(state, accepted)
	if err := timed(&spent.write, func() error { return s.fs.WriteFile(path, data) }); err != nil {
		return err
	}
	if err := timed(&spent.fsync, func() error { return s.fs.SyncAll(path) }); err != nil {
		return err
	}
	err := timed(&spent.directory, func() error { return s.syncLeaderDirectory(leader, dir) })
	if err != nil {
		s.log.Warn("append refused: batch directory sync failed",
			"leader", leader, "epoch", state.FragmentEpoch, logline.Error(err))
	}
	return err
}

func followerLog(state wire.FollowerState) logtier.FollowerLog {
	return logtier.FollowerLog{
		FragmentEpoch: state.FragmentEpoch,
		Base:          state.Base,
		End:           state.End,
		SealedTo:      state.SealedTo,
	}
}

func (s *Store) Seal(req wire.SealReq) (resp wire.SealResp, err error) {
	if trace.NodeLog.On() {
		began := time.Now()
		defer func() {
			traceStore(context.Background(), "nodelog.store.seal", req.Leader, req.Epoch, req, resp, err, began)
		}()
	}
	guard := s.guard(req.Leader)
	guard.Lock()
	defer guard.Unlock()
	state, err := s.Load(req.Leader)
	if err != nil {
		return wire.SealResp{}, err
	}
	log := followerLog(state)
	end := log.Seal(req.Epoch)
	sealed := state
	sealed.SealedTo = log.SealedTo
	if err := s.Persist(req.Leader, sealed); err != nil {
		return wire.SealResp{}, err
	}
	tail, err := s.readTail(req.Leader)
	if err != nil {
		return wire.SealResp{}, err
	}
	resp = wire.SealResp{
		End:               end,
		Base:              state.Base,
		HeldFragmentEpoch: state.FragmentEpoch,
	}
	certified := wire.TailRange{FragmentEpoch: state.FragmentEpoch, Base: state.Base, End: end, Complete: true}
	if tail.Range == certified {
		resp.FragmentEpoch = state.FragmentEpoch
	} else {
		s.log.Warn("sealed follower cannot certify its incomplete retained range",
			"leader", req.Leader, "fragment_epoch", state.FragmentEpoch, "base", state.Base, "end", end)
		traceDecision(context.Background(), "nodelog.store.seal.uncertified", req.Leader, req.Epoch,
			"retained range incomplete", slog.Any("tail", tail.Range))
	}
	return resp, nil
}

func (s *Store) GCFragments(ctx context.Context) {
	if s.records == nil {
		return
	}
	for _, leader := range s.FollowedSessions() {
		record, found, err := outcome.Get(s.records.ReadRecord(ctx, leader))
		if err == nil && !found && s.superseded(ctx, leader) {
			s.gcSuperseded(leader)
			continue
		}
		if err != nil || !found {
			reason := "record absent"
			if err != nil {
				reason = "record unreadable"
			}
			traceDecision(ctx, "nodelog.store.gc.skip", leader, 0, reason, trace.Err(err))
			continue
		}
		s.gcFragment(leader, &record)
	}
}

func (s *Store) superseded(ctx context.Context, leader string) bool {
	node, generation, ok := strings.Cut(leader, "/")
	if !ok || generation == "" {
		return false
	}
	_, found, err := outcome.Get(s.records.ReadRecord(ctx, node))
	return err == nil && found
}

func (s *Store) gcSuperseded(leader string) {
	guard := s.guard(leader)
	guard.Lock()
	defer guard.Unlock()
	state, err := s.Load(leader)
	if err != nil || state.FragmentEpoch == 0 {
		return
	}
	s.closeFragment(leader, state, "superseded session's fragments removed")
}

func (s *Store) gcFragment(leader string, record *logtier.LogRecord) {
	guard := s.guard(leader)
	guard.Lock()
	defer guard.Unlock()
	state, err := s.Load(leader)
	if err != nil || state.FragmentEpoch == 0 || !logtier.FragmentClosed(record, state.FragmentEpoch) {
		if trace.NodeLog.On() {
			traceDecision(context.Background(), "nodelog.store.gc.keep", leader, state.FragmentEpoch,
				"fragment not closed by the record, or state unreadable", slog.Any("record", record), trace.Err(err))
		}
		return
	}
	s.closeFragment(leader, state, "closed epoch's fragments removed")
}

func (s *Store) closeFragment(leader string, state wire.FollowerState, why string) {
	closed := state
	closed.Base = state.End
	closed.SealedTo = max(state.SealedTo, state.FragmentEpoch)
	if state.Base == state.End {
		if isFile, _, err := outcome.Get(s.fs.IsFile(filepath.Join(s.dir(leader), stateFile))); err == nil && isFile {
			_ = s.Persist(leader, closed)
			traceDecision(context.Background(), "nodelog.store.gc.closed", leader, state.FragmentEpoch,
				"fragment already empty: seal mark raised, files left (ledger 13.6)", slog.Any("state", closed))
			return
		}
	}
	_ = s.removeThrough(leader, math.MaxUint64)
	if s.Persist(leader, closed) == nil {
		s.log.Info("fragment GC: "+why, "leader", leader, "epoch", state.FragmentEpoch)
		traceDecision(context.Background(), "nodelog.store.gc.closed", leader, state.FragmentEpoch,
			why, slog.Any("state", closed))
	}
}
