package authority

import (
	"slices"

	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/arith"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
)

type stage interface{ isStage() }

type (
	notStarted struct{}

	reading struct {
		op     core.OpId
		try    attempt
		unsure bool
	}

	writing struct {
		op  core.OpId
		try attempt
	}

	held struct{ grant grant }

	waiting struct {
		spec   core.NodeLeaseSpec
		timer  uint64
		nudged bool
	}

	fenced struct{}
)

func (notStarted) isStage() {}
func (reading) isStage()    {}
func (writing) isStage()    {}
func (held) isStage()       {}
func (waiting) isStage()    {}
func (fenced) isStage()     {}

type attempt struct {
	record      core.NodeLeaseRecord
	beganMonoMs uint64
	basis       basis
	nudged      bool
}

type basis interface{ isBasis() }

type (
	first struct {
		spec   core.NodeLeaseSpec
		resume bool
		before option.Opt[Clocks]
	}
	renewal struct{ of grant }
)

func (first) isBasis()   {}
func (renewal) isBasis() {}

type grant struct {
	spec        core.NodeLeaseSpec
	record      core.NodeLeaseRecord
	beganMonoMs uint64
	timer       uint64
	strays      []core.NodeLeaseRecord
	rooms       LocalRead
}

const maxStrays = 4

func (g grant) ends() Clocks {
	return Clocks{WallMs: g.record.ExpiresMs, MonoMs: arith.SatAddU64(g.beganMonoMs, g.spec.TtlMs)}
}

func (g grant) validAt(now Clocks) bool {
	return now.before(g.ends())
}

func (g grant) withStray(record core.NodeLeaseRecord) grant {
	g.strays = append(slices.Clone(g.strays), record)
	if len(g.strays) > maxStrays {
		g.strays = g.strays[1:]
	}
	return g
}

func (l *Lease) grant() (grant, bool) {
	switch stage := l.stage.(type) {
	case held:
		return stage.grant, true
	case reading:
		return stage.try.renews()
	case writing:
		return stage.try.renews()
	case notStarted, waiting, fenced:
	}
	return grant{}, false
}

func (a attempt) renews() (grant, bool) {
	switch basis := a.basis.(type) {
	case renewal:
		return basis.of, true
	case first:
	}
	return grant{}, false
}
