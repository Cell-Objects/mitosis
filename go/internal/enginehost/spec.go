package enginehost

import (
	"errors"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/engine/wire"
)

type Class uint8

const (
	Dedicated Class = iota
	Shard
	Quarantine
)

func (c Class) String() string {
	return [...]string{"dedicated", "shard", "quarantine"}[c]
}

func (c Class) wire() wire.EngineClass {
	if c == Dedicated {
		return wire.EngineClass_ENGINE_CLASS_DEDICATED
	}
	return wire.EngineClass_ENGINE_CLASS_SHARD
}

type Sandbox struct {
	Seccomp, Landlock bool
	Cgroup            string
	NoNetwork         bool
}

func (s Sandbox) check() error {
	if s != (Sandbox{}) {
		return errors.New("the engine sandbox (seccomp, Landlock, cgroup, network namespace) is not implemented")
	}
	return nil
}

type Spec struct {
	ID                       string
	Class                    Class
	OnDemand                 bool
	Program                  *Program
	Env                      []string
	OOMScoreAdd              int
	DataDir                  string
	Node                     string
	Region                   string
	WorkerThreads            uint32
	HeapLimitBytes           uint64
	HandlerBudget            time.Duration
	Sandbox                  Sandbox
	CallerWaits, NobodyWaits time.Duration
	AlarmRun                 time.Duration
	WorkerNotReading         time.Duration
	Settings                 map[string]string
}

type Timing struct {
	Ready                          time.Duration
	MinBackoff, MaxBackoff, Stable time.Duration
	MaxStartFailures               int
	FailureDecay                   time.Duration
	Probe, StallKill               time.Duration
	Stop                           time.Duration
}

func (t Timing) withDefaults() Timing {
	set := func(value *time.Duration, fallback time.Duration) {
		if *value == 0 {
			*value = fallback
		}
	}
	set(&t.Ready, 60*time.Second)
	set(&t.MinBackoff, 100*time.Millisecond)
	set(&t.MaxBackoff, 10*time.Second)
	set(&t.Stable, 30*time.Second)
	set(&t.FailureDecay, 60*time.Second)
	set(&t.Stop, 5*time.Second)
	set(&t.Probe, 5*time.Second)
	set(&t.StallKill, 60*time.Second)
	if t.MaxStartFailures == 0 {
		t.MaxStartFailures = 5
	}
	return t
}
