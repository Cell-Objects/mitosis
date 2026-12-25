package node

import (
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/actor"
)

type logClock struct{ env *actor.SystemEnv }

func (c logClock) WallMs() uint64 { return c.env.WallMs() }

func (c logClock) Now() time.Duration { return time.Duration(c.env.MonoMs()) * time.Millisecond }

func (logClock) NewTimer(d time.Duration) (<-chan time.Time, func() bool) {
	timer := time.NewTimer(d)
	return timer.C, timer.Stop
}
