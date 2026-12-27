package replicator

import (
	"context"
	"io/fs"
	"log/slog"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"

	"github.com/Cell-Objects/mitosis-go/go/internal/core/arith"
	"github.com/Cell-Objects/mitosis-go/go/internal/facets/place"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/cache"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
	"github.com/Cell-Objects/mitosis-go/go/internal/trace"
)

const resyncEvery = 60

type preservedCache struct {
	mu      sync.Mutex
	entries map[string]cache.CacheEntry
	bytes   uint64
	read    bool
	prunes  int
}

func entryOf(info fs.FileInfo) cache.CacheEntry {
	return cache.CacheEntry{LastUsedMs: info.ModTime().UnixMilli(), Bytes: uint64(info.Size())}
}

func (p *preservedCache) insert(path string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	read := outcome.File(os.Stat(path))
	tracePreserved("insert", path, read)
	info, found, err := outcome.Get(read)
	if err != nil {
		p.read = false
		return err
	}
	p.drop(path)
	if !found {
		return nil
	}
	if p.entries == nil {
		p.entries = map[string]cache.CacheEntry{}
	}
	p.entries[path] = entryOf(info)
	p.bytes = arith.SatAddU64(p.bytes, uint64(info.Size()))
	return nil
}

func (p *preservedCache) forget(path string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.drop(path)
}

func (p *preservedCache) forgetIn(dir string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for path := range p.entries {
		if strings.HasPrefix(path, dir+string(filepath.Separator)) {
			p.drop(path)
		}
	}
}

func (p *preservedCache) drop(path string) {
	if entry, ok := p.entries[path]; ok {
		delete(p.entries, path)
		p.bytes = arith.SatSubU64(p.bytes, entry.Bytes)
	}
}

func (p *preservedCache) prune(watch string, maxBytes uint64) (kept, evicted int, bytes uint64, err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	var first error
	if !p.read || p.prunes >= resyncEvery {
		first = p.adopt(watch)
	} else {
		p.prunes++
	}
	pinned := map[string]bool{}
	for p.bytes > maxBytes {
		var pinnedBytes uint64
		var paths []string
		var entries []cache.CacheEntry
		for _, path := range slices.Sorted(maps.Keys(p.entries)) {
			if pinned[path] {
				pinnedBytes = arith.SatAddU64(pinnedBytes, p.entries[path].Bytes)
			} else {
				paths = append(paths, path)
				entries = append(entries, p.entries[path])
			}
		}
		plan := cache.PlanEviction(entries, arith.SatSubU64(maxBytes, pinnedBytes))
		if len(plan) == 0 {
			break
		}
		for _, i := range plan {
			err := outcome.Removed(os.Remove(paths[i]))
			if err == nil {
				removeIfEmpty(filepath.Dir(paths[i]))
			}
			if err != nil {
				pinned[paths[i]] = true
				if first == nil {
					first = err
				}
				continue
			}
			p.drop(paths[i])
			evicted++
		}
	}
	if first != nil {
		return 0, 0, 0, first
	}
	return len(p.entries), evicted, p.bytes, nil
}

func (p *preservedCache) adopt(watch string) error {
	entries := map[string]cache.CacheEntry{}
	bytes := uint64(0)
	for stack := []string{watch}; len(stack) > 0; {
		dir := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		items, err := readAdoptionDir(watch, dir)
		if err != nil {
			return err
		}
		for _, item := range items {
			path := filepath.Join(dir, item.Name())
			if item.IsDir() {
				if item.Name() != filepath.Base(place.Folder(""))+asideSuffix {
					stack = append(stack, path)
				}
				continue
			}
			if filepath.Ext(path) != keptSuffix {
				continue
			}
			read := outcome.File(os.Stat(path))
			tracePreserved("adopt", path, read)
			info, found, err := outcome.Get(read)
			if err != nil {
				return err
			}
			if !found {
				continue
			}
			entries[path] = entryOf(info)
			bytes = arith.SatAddU64(bytes, uint64(info.Size()))
		}
	}
	p.entries, p.bytes, p.prunes, p.read = entries, bytes, 0, true
	return nil
}

func readAdoptionDir(watch, dir string) ([]os.DirEntry, error) {
	for attempt := 0; ; attempt++ {
		items, vanished := os.ReadDir(dir)
		listing := outcome.File(items, vanished)
		tracePreserved("adopt_dir", dir, listing)
		if _, found, err := outcome.Get(listing); found || err != nil {
			return items, err
		}
		info, there, err := outcome.Get(outcome.File(os.Stat(dir)))
		switch {
		case err != nil:
			return nil, err
		case !there && dir == watch:
			return nil, vanished
		case !there:
			return nil, nil
		case !info.IsDir() || attempt > 0:
			return nil, vanished
		}
	}
}

func tracePreserved[T any](what, path string, read outcome.Read[T]) {
	if trace.Replica.On() {
		trace.Replica.Event(context.Background(), "replica.preserved."+what, trace.Answer(read, slog.String("path", path))...)
	}
}
