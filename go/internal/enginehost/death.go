package enginehost

import (
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
)

type killer string

const (
	byNode   killer = "node"
	byMemory killer = "memory"
	byOther  killer = "outside"
)

type death struct {
	state string
	by    killer
}

func deathOf(state *os.ProcessState, nodeKilled bool, memory *memoryKills) death {
	if state == nil {
		return death{state: "the process is gone"}
	}
	d := death{state: state.String()}
	status, ok := state.Sys().(syscall.WaitStatus)
	if !ok || !status.Signaled() || status.Signal() != syscall.SIGKILL {
		return d
	}
	switch {
	case nodeKilled:
		d.by = byNode
	case memory.rose():
		d.by = byMemory
	default:
		d.by = byOther
	}
	return d
}

func (d death) String() string {
	switch d.by {
	case byMemory:
		return "the system killed it, out of memory; the node did not (" + d.state + ")"
	case byOther:
		return "killed from outside, the node did not do it: by Linux for memory (its log says so), or by somebody's kill (" + d.state + ")"
	case byNode:
	}
	return d.state
}

type explained struct {
	mu     sync.Mutex
	deaths uint64
}

type memoryKills struct {
	file  string
	count uint64
	told  *explained
	by    uint64
}

func memoryKillsOf(pid int, told *explained) *memoryKills {
	m := &memoryKills{told: told}
	cgroups, err := os.ReadFile(fmt.Sprintf("/proc/%d/cgroup", pid))
	if err != nil {
		return m
	}
	for line := range strings.Lines(string(cgroups)) {
		if path, ok := strings.CutPrefix(strings.TrimSuffix(line, "\n"), "0::"); ok {
			m.file = filepath.Join("/sys/fs/cgroup", path, "memory.events")
		}
	}
	m.seen()
	return m
}

func (m *memoryKills) seen() {
	m.told.mu.Lock()
	defer m.told.mu.Unlock()
	m.count, _ = m.read()
	m.by = m.told.deaths
}

func (m *memoryKills) rose() bool {
	m.told.mu.Lock()
	defer m.told.mu.Unlock()
	now, known := m.read()
	if !known || now <= m.count+(m.told.deaths-m.by) {
		return false
	}
	m.told.deaths++
	return true
}

func (m *memoryKills) read() (uint64, bool) {
	if m.file == "" {
		return 0, false
	}
	events, err := os.ReadFile(m.file)
	if err != nil {
		return 0, false
	}
	return oomKills(string(events))
}

func oomKills(events string) (uint64, bool) {
	for line := range strings.Lines(events) {
		if text, ok := strings.CutPrefix(line, "oom_kill "); ok {
			count, err := strconv.ParseUint(strings.TrimSpace(text), 10, 64)
			return count, err == nil
		}
	}
	return 0, false
}

func exiting(pid int) bool {
	const beginsToExit = 0x4
	fields, err := statFields(fmt.Sprintf("/proc/%d/stat", pid))
	if err != nil {
		return false
	}
	flags, err := strconv.ParseUint(fields[6], 10, 64)
	return err == nil && flags&beginsToExit != 0 || fields[0] == "Z"
}

func statFields(path string) ([]string, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	_, rest, _ := strings.Cut(string(data[strings.LastIndexByte(string(data), ')')+1:]), " ")
	fields := strings.Fields(rest)
	if len(fields) < 20 {
		return nil, fmt.Errorf("%s has %d fields", path, len(fields))
	}
	return fields, nil
}

func doing(pid int) string {
	words := []struct{ letter, word string }{
		{"R", "running"}, {"D", "waiting for the disk"}, {"T", "stopped"}, {"t", "stopped by a debugger"}, {"S", "sleeping"},
	}
	threads, _ := filepath.Glob(fmt.Sprintf("/proc/%d/task/*/stat", pid))
	counts := map[string]int{}
	for _, thread := range threads {
		if fields, err := statFields(thread); err == nil {
			counts[fields[0]]++
		}
	}
	var parts []string
	for _, w := range words {
		if n := counts[w.letter]; n > 0 {
			parts = append(parts, fmt.Sprintf("%d %s", n, w.word))
		}
	}
	if len(parts) == 0 {
		return "unknown"
	}
	return strings.Join(parts, ", ")
}
