package fleetclock

import (
	"cmp"
	"context"
	"log/slog"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/testhooks"
)

type Shared struct {
	lock    sync.Mutex
	clock   Clock
	setup   Setup
	others  []Node
	answers map[string][]heard
	warned  time.Duration
	rough   bool
}

type Setup struct {
	Voters    int                                        `required:"says how many machines vote on the time, this one included (ClockVoters)"`
	Machine   string                                     `required:"says which machine this is: two nodes on one machine are one vote (ThisMachine)"`
	Stopwatch func() time.Duration                       `required:"measures how long a question took, and counts on between two votes"`
	MyTime    func() time.Time                           `required:"reads this machine's own clock, which is its vote (MachineTime)"`
	Nodes     func(context.Context) ([]Node, error)      `required:"lists the other nodes whose lease is alive"`
	Ask       func(context.Context, Node) (Reply, error) `required:"asks another node what its machine's clock says"`
	Log       *slog.Logger
}

type Node struct{ Name, Machine, Addr string }

type Reply struct {
	Time    time.Time     `json:"time"`
	Held    time.Duration `json:"held"`
	Machine string        `json:"machine"`
}

type heard struct {
	answer Answer
	myTime time.Time
	watch  time.Duration
}

var process Shared

func OfThisProcess() *Shared { return &process }

func Now() time.Time { return process.Now() }

func (s *Shared) Now() time.Time {
	s.lock.Lock()
	defer s.lock.Unlock()
	myTime, watch := s.read()
	return s.clock.Now(watch, myTime)
}

func (s *Shared) AlarmDue(at time.Time) bool {
	s.lock.Lock()
	defer s.lock.Unlock()
	_, watch := s.read()
	return s.clock.AlarmDue(at, watch)
}

func (s *Shared) HasTime() bool {
	s.lock.Lock()
	defer s.lock.Unlock()
	return s.clock.voted
}

func (s *Shared) read() (myTime time.Time, watch time.Duration) {
	if s.setup.MyTime == nil {
		return MachineTime(), 0
	}
	myTime = s.setup.MyTime()
	return myTime, s.setup.Stopwatch()
}

func MachineTime() time.Time {
	return time.Now().Round(0).Add(time.Duration(testhooks.WallShiftMs()) * time.Millisecond)
}

func ThisMachine() (string, error) {
	if name := testhooks.Machine(); name != "" {
		return name, nil
	}
	return startID()
}

const lookEvery = 30

func (s *Shared) look(ctx context.Context) {
	limited, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	nodes, err := s.setup.Nodes(limited)
	if err != nil {
		return
	}
	slices.SortFunc(nodes, func(a, b Node) int { return cmp.Compare(a.Name, b.Name) })
	var others []Node
	for _, node := range nodes {
		sameMachine := func(other Node) bool { return other.Machine == node.Machine }
		known := node.Machine == "" || node.Machine == s.setup.Machine || slices.ContainsFunc(others, sameMachine)
		if !known && len(others) < s.setup.Voters-1 {
			others = append(others, node)
		}
	}
	s.lock.Lock()
	defer s.lock.Unlock()
	s.others = others
	for machine := range s.answers {
		if !slices.ContainsFunc(others, func(other Node) bool { return other.Machine == machine }) {
			delete(s.answers, machine)
		}
	}
}

const (
	askEvery = time.Second
	askLimit = 800 * time.Millisecond
)

func (s *Shared) Run(ctx context.Context, setup Setup) {
	s.lock.Lock()
	s.setup, s.answers = setup, map[string][]heard{}
	s.lock.Unlock()

	looked := make(chan struct{})
	var looking sync.WaitGroup
	defer looking.Wait()
	looking.Go(func() {
		s.look(ctx)
		close(looked)
		seconds := 0
		every(ctx, time.Second, func() {
			seconds++
			if !s.HasTime() || seconds%lookEvery == 0 {
				s.look(ctx)
			}
		})
	})
	select {
	case <-looked:
	case <-time.After(askEvery):
	case <-ctx.Done():
	}

	s.askAll(ctx)
	every(ctx, askEvery, func() { s.askAll(ctx) })
}

func every(ctx context.Context, pause time.Duration, f func()) {
	ticker := time.NewTicker(pause)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			f()
		}
	}
}

func (s *Shared) askAll(ctx context.Context) {
	s.lock.Lock()
	others := s.others
	s.lock.Unlock()

	var asking sync.WaitGroup
	var answered atomic.Int32
	for _, other := range others {
		asking.Go(func() {
			if s.ask(ctx, other) {
				answered.Add(1)
			}
		})
	}
	asking.Wait()

	need := NeedToAgree(s.setup.Voters)
	s.lock.Lock()
	s.vote()

	if !s.clock.voted && int(answered.Load())+1 >= need {
		s.clock.disagreed++
	}
	rough := s.rough
	s.rough = false
	clock, watch := s.clock, s.setup.Stopwatch()
	warn := clock.CountsAlone(watch) && watch-s.warned >= WarnAfter
	if warn {
		s.warned = watch
	}
	s.lock.Unlock()
	clock.LogIfNoTime(s.setup.Log, s.setup.Voters, int(answered.Load()))
	if rough {
		s.setup.Log.Warn("the first time is a rough one: the machines' clocks are more than 100 ms apart, so alarms may ring too early or too late",
			"event", "fleet_clock_rough", "machines", s.setup.Voters, "must_agree", need, "may_be_off", clock.FirstMayBeOff().String(),
			"help", "look at the time service (chrony, systemd-timesyncd) of every machine")
	}
	if warn {
		s.setup.Log.Warn("no vote on the time for more than a minute: this machine counts on with its stopwatch",
			"event", "fleet_clock_alone", "machines", s.setup.Voters, "must_agree", need, "others_answered", answered.Load())
	}
}

func (s *Shared) ask(ctx context.Context, other Node) bool {
	limited, cancel := context.WithTimeout(ctx, askLimit)
	defer cancel()
	sent := s.setup.Stopwatch()
	reply, err := s.setup.Ask(limited, other)
	if err != nil || reply.Machine != other.Machine {
		return false
	}
	s.lock.Lock()
	defer s.lock.Unlock()
	myTime, watch := s.read()
	answer, err := Measure(sent, watch, reply.Held, reply.Time, myTime)
	if err != nil {
		return false
	}
	list := append(s.answers[other.Machine], heard{answer, myTime, watch})
	s.answers[other.Machine] = list[max(0, len(list)-Keep):]
	s.vote()
	return true
}

func (s *Shared) vote() {
	myTime, watch := s.read()
	var fastest []Answer
	for _, other := range s.others {
		var recent []Answer
		for _, h := range s.answers[other.Machine] {
			if watch-h.watch > Keep*askEvery {
				continue
			}
			wasSet := myTime.Sub(h.myTime) - (watch - h.watch)
			recent = append(recent, Answer{Ahead: h.answer.Ahead - wasSet, Trip: h.answer.Trip})
		}
		if best, ok := Fastest(recent); ok {
			fastest = append(fastest, best)
		}
	}
	need := NeedToAgree(s.setup.Voters)
	agreed, ok := Vote(fastest, need, ClockMayBeOff)
	if !ok && !s.clock.voted {
		agreed, ok = Vote(fastest, need, s.clock.FirstMayBeOff())
		s.rough = ok
	}
	if ok {
		s.clock.Voted(watch, myTime, agreed)
	}
}
