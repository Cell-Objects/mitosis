package node

import (
	"bytes"
	"context"
	"errors"
	"io/fs"
	"log/slog"
	"os"
	"runtime/metrics"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/actor"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/arith"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
	"github.com/Cell-Objects/mitosis-go/go/internal/engine/conn"
	"github.com/Cell-Objects/mitosis-go/go/internal/engine/wire"
	"github.com/Cell-Objects/mitosis-go/go/internal/enginehost"
	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
	policyoutcome "github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
)

const loadSamplePeriod = time.Second

const engineCallWait = 500 * time.Millisecond

const clockTicks = 100

type sampler struct {
	log    *slog.Logger
	root   fs.FS
	slots  *appSlots
	engine func() (*enginehost.Instance, error)

	mu        sync.Mutex
	lastTicks uint64
	lastAt    time.Time

	shedding   atomic.Bool
	told       map[string]bool
	changed    chan struct{}
	fleetClock func(ctx context.Context, instance *enginehost.Instance)

	reports atomic.Pointer[[]engineReport]
	wallMs  func() uint64
}

type engineReport struct {
	Engine              string `json:"engine"`
	ResidentBytes       uint64 `json:"resident_bytes"`
	AllocatedBytes      uint64 `json:"allocated_bytes"`
	AllocatorSlackBytes uint64 `json:"allocator_slack_bytes"`
	V8HeapBytes         uint64 `json:"v8_heap_bytes"`
	V8ExternalBytes     uint64 `json:"v8_external_bytes"`
	SqliteCacheBytes    uint64 `json:"sqlite_cache_bytes"`
	SampledMs           uint64 `json:"sampled_ms"`
}

func reportOf(engine string, mem *wire.EngineMem, atMs uint64) engineReport {
	return engineReport{
		Engine: engine, ResidentBytes: mem.GetResidentBytes(), AllocatedBytes: mem.GetAllocatedBytes(),
		AllocatorSlackBytes: mem.GetAllocatorSlackBytes(), V8HeapBytes: mem.GetV8HeapBytes(),
		V8ExternalBytes: mem.GetV8ExternalBytes(), SqliteCacheBytes: mem.GetSqliteCacheBytes(), SampledMs: atMs,
	}
}

func (s *sampler) remember(reports []engineReport) {
	slices.SortFunc(reports, func(a, b engineReport) int { return strings.Compare(a.Engine, b.Engine) })
	s.reports.Store(&reports)
}

func (s *sampler) engineReports() []engineReport {
	if reports := s.reports.Load(); reports != nil {
		return *reports
	}
	return []engineReport{}
}

func newSampler(log *slog.Logger, engine func() (*enginehost.Instance, error), slots *appSlots, wallMs func() uint64) *sampler {
	return &sampler{log: log, engine: engine, slots: slots, wallMs: wallMs, root: os.DirFS("/"), changed: make(chan struct{}, 1)}
}

func (s *sampler) run(ctx context.Context, handle *actor.Handle) {
	tick := time.NewTicker(loadSamplePeriod)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-s.changed:
			s.tellShedding(ctx)
			continue
		case <-tick.C:
		}
		sample := s.sample(ctx)
		if err := handle.Tell(actor.MsgSampleLoad{Sample: sample}); err != nil {
			return
		}
		s.tellShedding(ctx)
	}
}

func (s *sampler) sample(ctx context.Context) actor.HostSample {
	page := uint64(os.Getpagesize())
	nodeRSS := sampleCounter(s.statmRSS("self")) * page
	nodeSlack := goFreeHeap()
	ticks := sampleCounter(s.cpuTicks("self"))
	var engineRSS, engineSlack uint64
	engineFigures := false
	type figures struct {
		rss, slack, ticks uint64
		trimmed           bool
		report            *engineReport
	}
	instances := s.instances()
	collected := make(chan figures, len(instances))
	for instance, slot := range instances {
		go func() {
			if s.fleetClock != nil {
				s.fleetClock(ctx, instance)
			}
			var f figures
			pid := strconv.Itoa(instance.Pid)
			trimmed := s.trim(ctx, instance)
			if f.rss, f.slack, f.trimmed = engineMemory(trimmed); !f.trimmed {
				f.rss = sampleCounter(s.statmRSS(pid)) * page
			} else if mem, err := policyoutcome.Pointer(trimmed); err == nil {
				report := reportOf(instance.ID, mem, s.wallMs())
				f.report = &report
			}
			f.ticks = sampleCounter(s.cpuTicks(pid))
			if slot != nil {
				slot.recordRSS(instance, f.rss)
			}
			collected <- f
		}()
	}
	reports := []engineReport{}
	for range instances {
		f := <-collected
		engineRSS += f.rss
		engineSlack += f.slack
		ticks += f.ticks
		engineFigures = engineFigures || f.trimmed
		if f.report != nil {
			reports = append(reports, *f.report)
		}
	}
	s.remember(reports)
	rss := nodeRSS + engineRSS
	sample := actor.HostSample{
		CPUPercentX100: s.cpuPercent(ticks),
		RssBytes:       rss,
		InUseBytes:     arith.SatSubU64(rss, nodeSlack+engineSlack),
		OpenFDs:        sampleCounter(s.openFDs()),
		FDLimit:        fdLimit(),
	}
	sample.CgroupCurrentBytes, sample.CgroupWorkingSetBytes = s.cgroupMemory()
	if working, ok := sample.CgroupWorkingSetBytes.Get(); ok && sample.InUseBytes > working {
		sample.InUseBytes = working
	}
	traceSample(sample, engineFigures)
	return sample
}

func (s *sampler) instances() map[*enginehost.Instance]*engineSlot {
	result := make(map[*enginehost.Instance]*engineSlot)
	if s.slots == nil {
		if i := s.current(); i != nil {
			result[i] = nil
		}
		return result
	}
	for _, slot := range s.slots.engines {
		if slot.process == nil {
			continue
		}
		if i, err := slot.process.Current(); err == nil {
			result[i] = slot
		}
	}
	return result
}

func (s *sampler) current() *enginehost.Instance {
	instance, err := s.engine()
	if err != nil {
		return nil
	}
	return instance
}

func (s *sampler) trim(ctx context.Context, instance *enginehost.Instance) policyoutcome.Read[*wire.EngineMem] {
	ctx, cancel := context.WithTimeout(ctx, engineCallWait)
	defer cancel()
	return policyoutcome.FromPointer(instance.Trim(ctx))
}

func engineMemory(read policyoutcome.Read[*wire.EngineMem]) (resident, slack uint64, known bool) {
	mem, err := policyoutcome.Pointer(read)
	if err != nil || mem.GetResidentBytes() == 0 {
		return 0, 0, false
	}
	return mem.GetResidentBytes(), mem.GetAllocatorSlackBytes(), true
}

func (s *sampler) cpuPercent(ticks uint64) uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	defer func() { s.lastTicks, s.lastAt = ticks, now }()
	if s.lastAt.IsZero() {
		return 0
	}
	elapsed := now.Sub(s.lastAt).Seconds()
	if elapsed <= 0 {
		return 0
	}
	return uint64(float64(arith.SatSubU64(ticks, s.lastTicks)) / clockTicks / elapsed * 10_000)
}

func sampleCounter(read policyoutcome.Read[uint64]) uint64 {
	value, found, err := policyoutcome.Get(read)
	if err != nil {
		return 0
	}
	if !found {
		return 0
	}
	return value
}

func (s *sampler) statmRSS(pid string) policyoutcome.Read[uint64] {
	data, found, err := policyoutcome.Get(policyoutcome.File(fs.ReadFile(s.root, "proc/"+pid+"/statm")))
	if err != nil || !found {
		return policyoutcome.FromLookup(uint64(0), false, err)
	}
	fields := strings.Fields(string(data))
	if len(fields) < 2 {
		return policyoutcome.Failed[uint64]{Err: errors.New("missing resident page count")}
	}
	pages, err := strconv.ParseUint(fields[1], 10, 64)
	return policyoutcome.FromLookup(pages, true, err)
}

func (s *sampler) cpuTicks(pid string) policyoutcome.Read[uint64] {
	data, found, err := policyoutcome.Get(policyoutcome.File(fs.ReadFile(s.root, "proc/"+pid+"/stat")))
	if err != nil || !found {
		return policyoutcome.FromLookup(uint64(0), false, err)
	}
	end := bytes.LastIndexByte(data, ')')
	fields := strings.Fields(string(data[end+1:]))
	if end < 0 || len(fields) < 13 {
		return policyoutcome.Failed[uint64]{Err: errors.New("missing process CPU counters")}
	}
	user, userErr := strconv.ParseUint(fields[11], 10, 64)
	system, sysErr := strconv.ParseUint(fields[12], 10, 64)
	return policyoutcome.FromLookup(user+system, true, errors.Join(userErr, sysErr))
}

func (s *sampler) openFDs() policyoutcome.Read[uint64] {
	entries, found, err := policyoutcome.Get(policyoutcome.File(fs.ReadDir(s.root, "proc/self/fd")))
	return policyoutcome.FromLookup(uint64(len(entries)), found, err)
}

func (s *sampler) cgroupMemory() (current, workingSet option.Opt[uint64]) {
	for _, v := range []struct{ current, stat, inactive string }{
		{"sys/fs/cgroup/memory.current", "sys/fs/cgroup/memory.stat", "inactive_file"},
		{"sys/fs/cgroup/memory/memory.usage_in_bytes", "sys/fs/cgroup/memory/memory.stat", "total_inactive_file"},
	} {
		raw, found, err := policyoutcome.Get(policyoutcome.File(fs.ReadFile(s.root, v.current)))
		if err != nil || !found {
			continue
		}
		bytes, err := strconv.ParseUint(strings.TrimSpace(string(raw)), 10, 64)
		if err != nil {
			continue
		}
		stat, _, statErr := policyoutcome.Get(policyoutcome.File(fs.ReadFile(s.root, v.stat)))
		if statErr != nil {
			return option.Some(bytes), option.Some(bytes)
		}
		inactive, found := statValue(string(stat), v.inactive)
		if !found && v.inactive == "total_inactive_file" {
			inactive, _ = statValue(string(stat), "inactive_file")
		}
		working := bytes
		if inactive <= bytes {
			working = bytes - inactive
		}
		return option.Some(bytes), option.Some(working)
	}
	return option.None[uint64](), option.None[uint64]()
}

func statValue(stat, key string) (uint64, bool) {
	for line := range strings.Lines(stat) {
		fields := strings.Fields(line)
		if len(fields) >= 2 && fields[0] == key {
			value, err := strconv.ParseUint(fields[1], 10, 64)
			return value, err == nil
		}
	}
	return 0, false
}

func fdLimit() uint64 {
	var limit syscall.Rlimit
	if syscall.Getrlimit(syscall.RLIMIT_NOFILE, &limit) != nil {
		return 0
	}
	return limit.Cur
}

func goFreeHeap() uint64 {
	sample := []metrics.Sample{{Name: "/memory/classes/heap/free:bytes"}}
	metrics.Read(sample)
	if sample[0].Value.Kind() != metrics.KindUint64 {
		return 0
	}
	return sample[0].Value.Uint64()
}

func (s *sampler) observe(shedding bool) {
	if s.shedding.Swap(shedding) != shedding {
		select {
		case s.changed <- struct{}{}:
		default:
		}
	}
}

func (s *sampler) tellShedding(ctx context.Context) {
	global := s.shedding.Load()
	current := map[string]bool{}
	for instance, slot := range s.instances() {
		shedding := global || slot != nil && slot.pressured.Load() == instance
		last := s.told[instance.ID]
		log := s.log
		if slot != nil {
			log = slot.log
		}
		if last != shedding && setShedding(ctx, instance, shedding, log) {
			last = shedding
		}
		current[instance.ID] = last
	}
	s.told = current
}

func setShedding(ctx context.Context, instance *enginehost.Instance, shedding bool, log *slog.Logger) bool {
	ctx, cancel := context.WithTimeout(ctx, engineCallWait)
	defer cancel()
	err := instance.SetShedding(ctx, shedding)
	traceShedding(instance.ID, shedding, err)
	var peer *conn.PeerError
	switch {
	case errors.As(err, &peer):
		log.Warn("the engine did not take the shedding flag", "event", "engine_shedding_refused", "engine", instance.ID,
			"shedding", shedding, logline.Error(err))
	case err != nil:
		return false
	}
	return true
}

type sheddingBoard struct {
	actor.LoadBoard
	sampler *sampler
}

func (b sheddingBoard) Store(load actor.NodeLoad) {
	b.LoadBoard.Store(load)
	b.sampler.observe(load.Pressured)
}
