package workflows

import (
	"github.com/Cell-Objects/mitosis-go/go/internal/core/arith"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/scope"
)

func IsInstance(cell string) bool { return scope.RuntimeClassOfCell(cell) == scope.Workflow }

const staysMs = 10_000

type LastUses struct {
	lastMs map[string]uint64
	line   []Use
}

type Use struct {
	Cell string
	atMs uint64
}

func (l *LastUses) Note(cell string, nowMonoMs uint64) {
	if at, known := l.lastMs[cell]; !IsInstance(cell) || known && at == nowMonoMs {
		return
	}
	if l.lastMs == nil {
		l.lastMs = map[string]uint64{}
	}
	l.lastMs[cell] = nowMonoMs
	l.line = append(l.line, Use{Cell: cell, atMs: nowMonoMs})
}

func (l *LastUses) Next(nowMonoMs uint64) (use Use, some bool) {
	for len(l.line) > 0 && arith.SatSubU64(nowMonoMs, l.line[0].atMs) >= staysMs {
		use, l.line = l.line[0], l.line[1:]
		if at, known := l.lastMs[use.Cell]; known && at == use.atMs {
			return use, true
		}
	}
	return Use{}, false
}

func (l *LastUses) Forget(use Use) bool {
	if l.lastMs[use.Cell] != use.atMs {
		return false
	}
	delete(l.lastMs, use.Cell)
	return true
}

func (l *LastUses) Empty() bool { return len(l.line) == 0 && len(l.lastMs) == 0 }
