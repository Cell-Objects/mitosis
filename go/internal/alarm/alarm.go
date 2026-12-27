package alarm

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/core/arith"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/bucket"
	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
	"github.com/Cell-Objects/mitosis-go/go/internal/trace"
)

const (
	retryCeiling    int64 = 6
	backoffBaseMs   int64 = 2_000
	maxBackoffShift int64 = 6
)

func AlarmRetry(nowMs, retry, countedRetry int64, countsAgainstLimit bool) (atMs int64, ok bool) {
	if countsAgainstLimit && countedRetry >= retryCeiling {
		return 0, false
	}
	shift := min(max(retry, 0), maxBackoffShift)
	return arith.SatAddI64(nowMs, backoffBaseMs*(int64(1)<<uint(shift))), true
}

const Prefix = "wake/"

func RunName(node, generation string) string { return node + "@" + RunMark(generation) }

func RunMark(generation string) string {
	var mark strings.Builder
	for i := 0; i < len(generation) && mark.Len() < 16; i++ {
		switch c := generation[i]; {
		case c >= '0' && c <= '9', c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c == '-', c == '_', c == '.':
			mark.WriteByte(c)
		}
	}
	return mark.String()
}

func SplitRun(run string) (node, mark string, ok bool) {
	at := strings.LastIndexByte(run, '@')
	if at <= 0 || at == len(run)-1 {
		return "", "", false
	}
	return run[:at], run[at+1:], true
}

func NoteKey(run string, atMs int64, cell string, n uint64) string {
	return fmt.Sprintf("%s%s/%016d/%s/%012d", Prefix, run, max(atMs, 0), cell, n)
}

func ParseNote(key string) (run string, atMs int64, cell string, n uint64, ok bool) {
	parts := strings.Split(strings.TrimPrefix(key, Prefix), "/")
	if !strings.HasPrefix(key, Prefix) || len(parts) != 4 || len(parts[1]) != 16 || len(parts[3]) != 12 || parts[2] == "" {
		return "", 0, "", 0, false
	}
	at, errAt := strconv.ParseInt(parts[1], 10, 64)
	n, errN := strconv.ParseUint(parts[3], 10, 64)
	if _, _, isRun := SplitRun(parts[0]); !isRun || errAt != nil || errN != nil {
		return "", 0, "", 0, false
	}
	return parts[0], at, parts[2], n, true
}

type Bucket interface {
	Put(ctx context.Context, key string, body []byte) error
	Delete(ctx context.Context, key string) error
	List(ctx context.Context, prefix string, each func(key string) bool) error
	Folders(ctx context.Context, prefix string) ([]string, error)
}

type Store struct{ *bucket.Store }

func (s Store) List(ctx context.Context, prefix string, each func(key string) bool) error {
	token := ""
	for {
		page, next, err := s.ObjectsPage(ctx, prefix, token, 1000)
		if err != nil {
			return err
		}
		for _, object := range page {
			if !each(object.Key) {
				return nil
			}
		}
		if token = next; token == "" {
			return nil
		}
	}
}

func (s Store) Folders(ctx context.Context, prefix string) ([]string, error) {
	return s.CommonPrefixes(ctx, strings.TrimSuffix(prefix, "/"))
}

type Host interface {
	Alarm(cell string) (atMs int64, armed bool, epoch, position uint64, open bool)
	Opened() []string
	Prove(ctx context.Context, cell string, epoch, position uint64) error
}

type Owners interface {
	Owner(ctx context.Context, cell string) (node string, epoch uint64, found bool, err error)
}

type Fleet interface {
	Gone(ctx context.Context, node, mark string) (bool, error)
}

type Peers interface {
	Note(ctx context.Context, node, cell string, atMs int64) error
}

var ErrRefused = errors.New("the other server refused the note")

type Tasks interface {
	Go(fn func(ctx context.Context))
	Block(ctx context.Context, start func(wake func())) bool
}

type goroutines struct {
	life  *lifetime
	bound time.Duration
}

func (g goroutines) Go(fn func(ctx context.Context)) {
	task := func() {
		ctx, cancel := context.WithTimeout(g.life.ctx, g.bound)
		defer cancel()
		fn(ctx)
	}
	g.life.begins.Lock()
	defer g.life.begins.Unlock()
	if g.life.ctx.Err() != nil {
		go task()
		return
	}
	g.life.tasks.Go(task)
}

func (goroutines) Block(ctx context.Context, start func(wake func())) bool {
	woken := make(chan struct{})
	var once sync.Once
	start(func() { once.Do(func() { close(woken) }) })
	select {
	case <-woken:
		return true
	case <-ctx.Done():
		select {
		case <-woken:
			return true
		default:
			return false
		}
	}
}

type Time interface {
	LatestMs() int64
	Stopwatch() float64
}

type note struct {
	key     string
	at      int64
	n       uint64
	acked   bool
	flying  bool
	trusted bool
	err     error
	waiters []func()
}

type object struct {
	notes            []*note
	lastEpoch        uint64
	lookAt, tidiedAt float64
	askedMin         int64
	tidying          bool
	wanted           int64
	pause            float64
}

type Notes struct {
	Bucket                             Bucket            `required:"holds the notes"`
	Host                               Host              `required:"says which alarm an open object holds, and proves its save"`
	Owners                             Owners            `required:"says who owns an object whose note is due"`
	Fleet                              Fleet             `required:"says which servers are gone, by this server's own stopwatch (D70)"`
	Peers                              Peers             `required:"hands a due note to the living server that owns its object"`
	Open                               func(cell string) `required:"opens an object whose note is due"`
	Clock                              Time              `required:"says whether a note's time may have come"`
	Node, Folder                       string
	TidyMs, AdoptMs, RereadMs, WriteMs float64
	LookMs                             float64
	LookMaxMs                          float64
	Tasks                              Tasks             `optional:"goroutines run the writes, each bounded by WriteMs"`
	Confirm                            func(cell string) `required:"tells the core that an open object's alarm has its note: until then the object is not evicted"`
	Log                                *slog.Logger

	mu         sync.Mutex
	life       lifetime
	seq        uint64
	cells      map[string]*object
	draining   bool
	handing    map[string]bool
	samples    chan []string `optional:"Start makes it"`
	bucketDown bool
}

type lifetime struct {
	ctx    context.Context
	end    context.CancelFunc
	begins sync.Mutex
	tasks  sync.WaitGroup
}

func (s *Notes) Start() {
	s.life.ctx, s.life.end = context.WithCancel(context.Background())
	s.cells, s.handing, s.samples = map[string]*object{}, map[string]bool{}, make(chan []string, 1)
	if s.Log == nil {
		s.Log = slog.Default()
	}
	s.TidyMs, s.AdoptMs = cmp.Or(s.TidyMs, 60_000), cmp.Or(s.AdoptMs, 60_000)
	s.RereadMs, s.WriteMs = cmp.Or(s.RereadMs, 600_000), cmp.Or(s.WriteMs, 30_000)
	s.LookMs = cmp.Or(s.LookMs, 5_000)
	s.LookMaxMs = max(cmp.Or(s.LookMaxMs, 3_600_000), s.LookMs)
	if s.Tasks == nil {
		s.Tasks = goroutines{life: &s.life, bound: time.Duration(s.WriteMs) * time.Millisecond}
	}
}

func (s *Notes) Close() {
	s.life.begins.Lock()
	s.life.end()
	s.life.begins.Unlock()
	s.life.tasks.Wait()
}

func (s *Notes) Drain() {
	s.mu.Lock()
	s.draining = true
	s.mu.Unlock()
}

func (s *Notes) stopping() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.draining
}

func (s *Notes) object(cell string) *object {
	o := s.cells[cell]
	if o == nil {
		o = &object{tidiedAt: math.Inf(-1), askedMin: math.MinInt64, wanted: math.MaxInt64}
		s.cells[cell] = o
	}
	return o
}

func (o *object) covered(atMs int64) bool {
	return slices.ContainsFunc(o.notes, func(n *note) bool { return n.acked && n.trusted && n.at <= atMs })
}

func (s *Notes) Covered(cell string, atMs int64) bool {
	atMs = max(atMs, 0)
	s.mu.Lock()
	defer s.mu.Unlock()
	o := s.object(cell)
	o.askedMin = min(o.askedMin, atMs)
	return o.covered(atMs)
}

func (s *Notes) Earliest(cell string) (atMs int64, ok bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, n := range s.object(cell).notes {
		if n.acked && n.trusted && (!ok || n.at < atMs) {
			atMs, ok = n.at, true
		}
	}
	return atMs, ok
}

func (s *Notes) write(cell string, o *object, atMs int64) *note {
	s.seq++
	n := &note{key: NoteKey(s.Folder, atMs, cell, s.seq), at: max(atMs, 0), n: s.seq, flying: true, trusted: true}
	o.notes = append(o.notes, n)
	s.Tasks.Go(func(ctx context.Context) {
		err := s.Bucket.Put(ctx, n.key, nil)
		s.mu.Lock()
		n.acked, n.flying, n.err = err == nil, false, err
		waiters := n.waiters
		n.waiters = nil
		s.mu.Unlock()
		for _, wake := range waiters {
			wake()
		}
		if err == nil && s.Confirm != nil {
			s.Confirm(cell)
		}
		if trace.Alarm.On() {
			trace.Alarm.Event(ctx, "alarm.note.write", trace.Cell(cell), slog.String("key", n.key), slog.Int64("at_ms", n.at), trace.Err(err))
		}
	})
	return n
}

func flight(o *object) *note {
	for _, n := range o.notes {
		if n.flying {
			return n
		}
	}
	return nil
}

func (s *Notes) wait(ctx context.Context, n *note) error {
	woken := s.Tasks.Block(ctx, func(wake func()) {
		s.mu.Lock()
		flying := n.flying
		if flying {
			n.waiters = append(n.waiters, wake)
		}
		s.mu.Unlock()
		if !flying {
			wake()
		}
	})
	if !woken {
		return ctx.Err()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return n.err
}

func (s *Notes) Gate(ctx context.Context, cell string, atMs int64) error {
	atMs = max(atMs, 0)
	for {
		s.mu.Lock()
		o := s.object(cell)
		o.askedMin = min(o.askedMin, atMs)
		if o.covered(atMs) {
			s.mu.Unlock()
			return nil
		}
		if f := flight(o); f != nil {
			o.wanted = min(o.wanted, atMs)
			s.mu.Unlock()
			if s.wait(ctx, f) != nil && ctx.Err() != nil {
				return ctx.Err()
			}
			continue
		}
		w := s.write(cell, o, min(atMs, o.wanted))
		o.wanted = math.MaxInt64
		s.mu.Unlock()
		if err := s.wait(ctx, w); err != nil {
			return err
		}
	}
}

func (s *Notes) Take(ctx context.Context, cell string, atMs int64) error {
	atMs = max(atMs, 0)
	s.mu.Lock()
	w := s.write(cell, s.object(cell), atMs)
	s.mu.Unlock()
	return s.wait(ctx, w)
}

func (s *Notes) Opened(cell string, epoch uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	o := s.object(cell)
	if o.lastEpoch+1 != epoch {
		for _, n := range o.notes {
			n.trusted = false
		}
	}
	o.lastEpoch = epoch
}

func (s *Notes) Moved(cell string, atMs int64, armed bool) {
	s.mu.Lock()
	o := s.cells[cell]
	stale := o != nil && slices.ContainsFunc(o.notes, func(n *note) bool { return !armed || n.at < atMs })
	s.mu.Unlock()
	if stale {
		s.Tasks.Go(func(ctx context.Context) { s.Tidy(ctx, cell) })
	}
}

func (s *Notes) drop(ctx context.Context, cell string, gone []*note) {
	if len(gone) == 0 {
		return
	}
	s.mu.Lock()
	s.forget(cell, gone)
	s.mu.Unlock()
	s.delete(ctx, cell, gone)
}

func (s *Notes) forget(cell string, gone []*note) {
	if o := s.cells[cell]; o != nil {
		o.notes = slices.DeleteFunc(o.notes, func(n *note) bool { return slices.Contains(gone, n) })
	}
}

func (s *Notes) delete(ctx context.Context, cell string, gone []*note) {
	for _, n := range gone {
		err := s.Bucket.Delete(ctx, n.key)
		if trace.Alarm.On() {
			trace.Alarm.Event(ctx, "alarm.note.delete", trace.Cell(cell), slog.String("key", n.key), trace.Err(err))
		}
	}
}

func (s *Notes) Tidy(ctx context.Context, cell string) {
	flying := func(o *object) bool { return slices.ContainsFunc(o.notes, func(n *note) bool { return n.flying }) }
	s.mu.Lock()
	o := s.object(cell)
	if flying(o) || o.tidying {
		s.mu.Unlock()
		return
	}
	since := s.seq
	o.askedMin, o.tidying = math.MaxInt64, true
	s.mu.Unlock()
	outcome := "tidied"
	defer func() {
		s.mu.Lock()
		o.tidying = false
		s.mu.Unlock()
		if trace.Alarm.On() {
			trace.Alarm.Event(ctx, "alarm.tidy", trace.Cell(cell), trace.Outcome(outcome))
		}
	}()
	at, armed, epoch, position, open := s.Host.Alarm(cell)
	if !open {
		outcome = "not_open"
		return
	}
	if err := s.Host.Prove(ctx, cell, epoch, position); err != nil {
		outcome = "unproven"
		return
	}
	switch owner, ownerEpoch, found, err := s.Owners.Owner(ctx, cell); {
	case err != nil:
		outcome = "owner_unread"
		return
	case !found || owner != s.Node || ownerEpoch != epoch:
		outcome = "not_mine"
		return
	}
	if at2, armed2, epoch2, position2, open2 := s.Host.Alarm(cell); !open2 || at2 != at || armed2 != armed || epoch2 != epoch || position2 != position {
		outcome = "newer"
		return
	}
	s.mu.Lock()
	if flying(o) {
		s.mu.Unlock()
		outcome = "writing"
		return
	}
	last := func() (last *note) {
		for _, n := range o.notes {
			if n.acked && (last == nil || n.n > last.n) {
				last = n
			}
		}
		return last
	}
	if l := last(); armed && (l == nil || !l.trusted || l.at != max(at, 0)) {
		w := s.write(cell, o, at)
		s.mu.Unlock()
		if s.wait(ctx, w) != nil {
			outcome = "unwritten"
			return
		}
		if at2, armed2, epoch2, position2, open2 := s.Host.Alarm(cell); !open2 || at2 != at || armed2 != armed || epoch2 != epoch || position2 != position {
			outcome = "newer"
			return
		}
		s.mu.Lock()
		if flying(o) || last() != w {
			s.mu.Unlock()
			outcome = "writing"
			return
		}
	}
	keep := last()
	if armed && o.askedMin < max(at, 0) || !armed && o.askedMin != math.MaxInt64 {
		s.mu.Unlock()
		outcome = "asked"
		return
	}
	var gone []*note
	for _, n := range o.notes {
		if (!armed || n != keep) && n.n <= since {
			gone = append(gone, n)
		}
	}
	s.forget(cell, gone)
	s.mu.Unlock()
	s.delete(ctx, cell, gone)
}

func (s *Notes) TidyDue(ctx context.Context, cell string) {
	latest := s.Clock.LatestMs()
	s.mu.Lock()
	o := s.cells[cell]
	due := o != nil && len(o.notes) > 0 && slices.MinFunc(o.notes, byTime).at <= latest
	s.mu.Unlock()
	if due {
		s.Tidy(ctx, cell)
	}
}

func (s *Notes) Look(ctx context.Context) {
	if s.stopping() {
		return
	}
	latest, now := s.Clock.LatestMs(), s.Clock.Stopwatch()
	s.mu.Lock()
	var due []string
	for cell, o := range s.cells {
		if len(o.notes) > 0 && slices.MinFunc(o.notes, byTime).at <= latest {
			due = append(due, cell)
		}
	}
	s.mu.Unlock()
	slices.Sort(due)
	others := map[string][]string{}
	for _, cell := range due {
		if _, _, _, _, open := s.Host.Alarm(cell); open {
			s.lookAtOpen(ctx, cell, now)
			continue
		}
		s.mu.Lock()
		o := s.object(cell)
		if now < o.lookAt {
			s.mu.Unlock()
			continue
		}
		o.lookAt = now + min(s.LookMs, 10_000)
		s.mu.Unlock()
		owner, _, found, err := s.Owners.Owner(ctx, cell)
		s.bucketAnswered(err)
		if err != nil {
			continue
		}
		mine := !found || owner == s.Node
		if !mine {
			gone, err := s.Fleet.Gone(ctx, owner, "")
			if err != nil {
				continue
			}
			mine = gone
		}
		if trace.Alarm.On() {
			trace.Alarm.Event(ctx, "alarm.note.look", trace.Cell(cell), slog.String("owner", owner), slog.Bool("open_here", mine))
		}
		if mine {
			s.mu.Lock()
			o.lookAt = now + cmp.Or(o.pause, s.LookMs)
			s.mu.Unlock()
			s.Open(cell)
			continue
		}
		others[owner] = append(others[owner], cell)
	}
	for _, owner := range slices.Sorted(maps.Keys(others)) {
		s.handOver(owner, others[owner])
	}
}

func (s *Notes) lookAtOpen(ctx context.Context, cell string, now float64) {
	s.mu.Lock()
	o := s.object(cell)
	o.pause = 0
	wait := now < o.tidiedAt
	if !wait {
		o.tidiedAt = now + min(s.LookMs, 5_000)
	}
	s.mu.Unlock()
	if !wait {
		s.Tidy(ctx, cell)
	}
}

func (s *Notes) StartFailed(cell string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if o := s.cells[cell]; o != nil {
		o.pause = min(cmp.Or(o.pause, s.LookMs)*2, s.LookMaxMs)
	}
}

func (s *Notes) Started(cell string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if o := s.cells[cell]; o != nil {
		o.pause = 0
	}
}

func (s *Notes) LookAgain() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lookAgain()
}

func (s *Notes) lookAgain() {
	for _, o := range s.cells {
		if o.pause != 0 {
			o.pause, o.lookAt = 0, 0
		}
	}
}

func (s *Notes) bucketAnswered(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err != nil {
		s.bucketDown = true
		return
	}
	if s.bucketDown {
		s.bucketDown = false
		s.lookAgain()
	}
}

func byTime(a, b *note) int { return cmp.Compare(a.at, b.at) }

func (s *Notes) handOver(owner string, cells []string) {
	s.mu.Lock()
	busy := s.handing[owner]
	s.handing[owner] = true
	s.mu.Unlock()
	if busy {
		return
	}
	s.Tasks.Go(func(ctx context.Context) {
		for _, cell := range cells {
			if s.stopping() || ctx.Err() != nil {
				break
			}
			began := s.Clock.Stopwatch()
			err := s.handNote(ctx, cell, owner)
			waited := s.Clock.Stopwatch() - began
			if err != nil && !errors.Is(err, ErrRefused) && waited > 1_000 {
				break
			}
		}
		s.mu.Lock()
		delete(s.handing, owner)
		s.mu.Unlock()
	})
}

func (s *Notes) handNote(ctx context.Context, cell, owner string) error {
	s.mu.Lock()
	all := slices.Clone(s.object(cell).notes)
	s.mu.Unlock()
	if len(all) == 0 {
		return nil
	}
	at := slices.MinFunc(all, byTime).at
	err := s.Peers.Note(ctx, owner, cell, at)
	if trace.Alarm.On() {
		trace.Alarm.Event(ctx, "alarm.note.hand_over", trace.Cell(cell), slog.String("owner", owner), slog.Int64("at_ms", at), trace.Err(err))
	}
	if err == nil {
		s.drop(ctx, cell, all)
	}
	return err
}

func (s *Notes) Adopt(ctx context.Context) (done bool) {
	done, _ = s.adoptFrom(ctx, func(string) bool { return true })
	return done
}

func (s *Notes) adoptFrom(ctx context.Context, some func(node string) bool) (done, waits bool) {
	folders, err := s.Bucket.Folders(ctx, Prefix)
	s.bucketAnswered(err)
	if err != nil {
		s.Log.Warn("the folders of alarm notes could not be listed; gone servers' notes are adopted at the next pass",
			"event", "alarm_notes_list_failed", logline.Error(err))
		return false, false
	}
	done = true
	var gone []string
	for _, folder := range folders {
		run := strings.TrimSuffix(strings.TrimPrefix(folder, Prefix), "/")
		node, mark, ok := SplitRun(run)
		if !ok || run == s.Folder || !some(node) {
			continue
		}
		switch over, err := s.Fleet.Gone(ctx, node, mark); {
		case err != nil:
			done = false
		case over:
			gone = append(gone, run)
		default:
			waits = true
		}
	}
	copied := s.adopt(ctx, gone)
	return copied && done, waits
}

const adoptAtOnce = 8

const copyForMs = 5_000

func (s *Notes) adopt(ctx context.Context, runs []string) (done bool) {
	var failed atomic.Bool
	found := map[string][]string{}
	times := map[string]int64{}
	for _, run := range runs {
		var keys []string
		if s.Bucket.List(ctx, Prefix+run+"/", func(key string) bool { keys = append(keys, key); return true }) != nil {
			failed.Store(true)
			continue
		}
		for _, key := range keys {
			from, at, cell, _, ok := ParseNote(key)
			if !ok || from != run {
				continue
			}
			if _, seen := found[cell]; !seen || at < times[cell] {
				times[cell] = at
			}
			found[cell] = append(found[cell], key)
		}
	}
	cells := slices.SortedFunc(maps.Keys(found), func(a, b string) int {
		return cmp.Or(cmp.Compare(times[a], times[b]), cmp.Compare(a, b))
	})
	began := s.Clock.Stopwatch()
	for some := range slices.Chunk(cells, adoptAtOnce) {
		if s.stopping() {
			return true
		}
		if s.Clock.Stopwatch()-began > copyForMs {
			return false
		}
		var left atomic.Int32
		left.Store(int32(len(some)))
		ended := !s.Tasks.Block(ctx, func(wake func()) {
			for _, cell := range some {
				s.Tasks.Go(func(ctx context.Context) {
					if !s.adoptObject(ctx, cell, found[cell], times[cell]) {
						failed.Store(true)
					}
					if left.Add(-1) == 0 {
						wake()
					}
				})
			}
		})
		if ended {
			return true
		}
	}
	return !failed.Load()
}

func (s *Notes) adoptObject(ctx context.Context, cell string, keys []string, atMs int64) (copied bool) {
	s.mu.Lock()
	w := s.write(cell, s.object(cell), atMs)
	s.mu.Unlock()
	err := s.wait(ctx, w)
	if trace.Alarm.On() {
		trace.Alarm.Event(ctx, "alarm.note.adopt", trace.Cell(cell), slog.Any("from", keys), slog.Int("notes", len(keys)), trace.Err(err))
	}
	copied = err == nil
	if copied {
		for _, key := range keys {
			_ = s.Bucket.Delete(ctx, key)
		}
	}
	return copied
}

func (s *Notes) Reread(ctx context.Context) {
	var found []string
	if err := s.Bucket.List(ctx, Prefix+s.Folder+"/", func(key string) bool { found = append(found, key); return true }); err != nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, key := range found {
		run, at, cell, n, ok := ParseNote(key)
		if !ok || run != s.Folder {
			continue
		}
		o := s.object(cell)
		if !slices.ContainsFunc(o.notes, func(m *note) bool { return m.key == key }) {
			o.notes = append(o.notes, &note{key: key, at: at, n: n, acked: true})
		}
	}
}

func (s *Notes) Run(ctx context.Context) {
	var loops sync.WaitGroup
	every := func(ms float64, step func(context.Context)) {
		loops.Go(func() {
			for {
				timer := time.NewTimer(period(ms))
				select {
				case <-ctx.Done():
					timer.Stop()
					return
				case <-timer.C:
				}
				step(ctx)
			}
		})
	}
	every(1_000, s.Look)
	every(s.TidyMs, func(ctx context.Context) {
		for _, cell := range s.Host.Opened() {
			s.Tidy(ctx, cell)
		}
	})
	loops.Go(func() { s.followFleet(ctx) })
	every(s.RereadMs, s.Reread)
	loops.Wait()
}

func period(ms float64) time.Duration {
	return time.Duration(min(ms, 86_400_000) * float64(time.Millisecond))
}
