package line

import (
	"fmt"
	"math"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/policy/config"
)

type End interface {
	error
	isEnd()
}

type Gone uint8

const (
	HungUp Gone = iota + 1
	Vanished
	Aborted
)

type Probe uint8

const (
	KeepAlive Probe = iota + 1
	Ping
)

type Limit uint8

const (
	Reach Limit = iota + 1
	App
	NobodyWaits
	SilentUpload
	Store
	AlarmRun
	WorkerNotReading
	GaveWay
)

type (
	CallerGone struct{ How Gone }
	PeerHungUp struct{ Err error }
	LineDead   struct {
		By  Probe
		Err error
	}
	OwnLimit  struct{ Whose Limit }
	NodeStops struct{}
)

func (CallerGone) isEnd() {}
func (PeerHungUp) isEnd() {}
func (LineDead) isEnd()   {}
func (OwnLimit) isEnd()   {}
func (NodeStops) isEnd()  {}

func (e CallerGone) Error() string {
	switch e.How {
	case HungUp:
		return "the caller hung up"
	case Vanished:
		return "the caller's line died"
	case Aborted:
		return "the caller aborted"
	}
	return "the caller left"
}

func (e PeerHungUp) Error() string { return "the other side hung up" }

func (e LineDead) Error() string {
	switch e.By {
	case KeepAlive:
		return "the line died: probes went unanswered"
	case Ping:
		return "the line died: a ping went unanswered"
	}
	return "the line died"
}

func (e OwnLimit) Error() string {
	switch e.Whose {
	case Reach:
		return "the other side was not reached in time"
	case App:
		return "the application's limit came"
	case NobodyWaits:
		return "nobody waited for it any more"
	case SilentUpload:
		return "the upload brought nothing"
	case Store:
		return "the bucket did not answer in time"
	case AlarmRun:
		return "the alarm handler ran its time"
	case WorkerNotReading:
		return "the Worker did not read the body it asked for"
	case GaveWay:
		return "it came too slowly while others needed its room"
	}
	return "a limit came"
}

func (NodeStops) Error() string { return "the node stops" }

func (e PeerHungUp) Unwrap() error { return e.Err }

func (e LineDead) Unwrap() error { return e.Err }

func Name(e End) string {
	switch e := e.(type) {
	case CallerGone:
		return "caller_gone." + e.How.name()
	case PeerHungUp:
		return "peer_hung_up"
	case LineDead:
		return "line_dead." + e.By.name()
	case OwnLimit:
		return "own_limit." + e.Whose.name()
	case NodeStops:
		return "node_stops"
	}
	return ""
}

func (g Gone) name() string {
	switch g {
	case HungUp:
		return "hung_up"
	case Vanished:
		return "vanished"
	case Aborted:
		return "aborted"
	}
	return "unknown"
}

func (p Probe) name() string {
	switch p {
	case KeepAlive:
		return "keepalive"
	case Ping:
		return "ping"
	}
	return "unknown"
}

func (l Limit) name() string {
	switch l {
	case Reach:
		return "reach"
	case App:
		return "app"
	case NobodyWaits:
		return "nobody_waits"
	case SilentUpload:
		return "silent_upload"
	case Store:
		return "store"
	case AlarmRun:
		return "alarm_run"
	case WorkerNotReading:
		return "worker_not_reading"
	case GaveWay:
		return "gave_way"
	}
	return "unknown"
}

type Probes struct {
	Idle, Every time.Duration
	Count       int
	Unacked     time.Duration
}

type Origin struct {
	Reach      time.Duration
	Probes     Probes
	Ping       time.Duration
	PingAnswer time.Duration
	Idle       time.Duration
	LetGo      time.Duration
	Sessions   int
	Socket     OriginSocket
}

type OriginSocket struct {
	Handshake time.Duration
	Stall     time.Duration
	Linger    time.Duration
}

type Visitor struct {
	Probes       Probes
	Head         time.Duration
	Idle         time.Duration
	NotReading   time.Duration
	SilentUpload time.Duration
	GivesWay     time.Duration
	Socket       VisitorSocket
}

type VisitorSocket struct {
	Flush     time.Duration
	Close     time.Duration
	Unclaimed time.Duration
}

type Peer struct {
	Reach            time.Duration
	Ping, PingAnswer time.Duration
	Idle             time.Duration
}

const PeerLetGo = 5 * time.Second

func (p Peer) ClientIdle() time.Duration { return p.Idle - PeerLetGo }

func (p Peer) Probes() Probes { return Probes{Idle: p.Ping, Every: p.Ping, Count: 9} }

type Bucket struct {
	Reach   time.Duration
	Answer  time.Duration
	Ceiling time.Duration
	Retries int
	Stall   time.Duration
	Probes  Probes
}

type Engine struct {
	Ask    time.Duration
	Silent time.Duration
}

type Worker struct {
	NotReading time.Duration
}

type Waits struct {
	CallerWaits time.Duration
	NobodyWaits time.Duration
	AlarmRun    time.Duration
}

type Rules struct {
	Origin  Origin
	Visitor Visitor
	Peer    Peer
	Bucket  Bucket
	Engine  Engine
	Worker  Worker
	Waits   Waits
}

type setting struct {
	name     string
	unit     time.Duration
	def      uint64
	min, max uint64
	zero     bool
	into     func(*Rules) *time.Duration
	count    func(*Rules) *int
}

var table = []setting{
	{name: "CELLOBJECTS_ALARM_RUN_S", unit: time.Second, def: 900, min: 1, max: 3600,
		into: func(r *Rules) *time.Duration { return &r.Waits.AlarmRun }},
	{name: "CELLOBJECTS_FETCH_TIMEOUT_S", unit: time.Second, def: 120, min: 1, max: math.MaxUint32,
		into: func(r *Rules) *time.Duration { return &r.Origin.Reach }},
	{name: "CELLOBJECTS_LINE_BUCKET_ANSWER_S", unit: time.Second, def: 15, min: 1, max: 60,
		into: func(r *Rules) *time.Duration { return &r.Bucket.Answer }},
	{name: "CELLOBJECTS_LINE_BUCKET_CEILING_S", unit: time.Second, def: 30, min: 1, max: 300,
		into: func(r *Rules) *time.Duration { return &r.Bucket.Ceiling }},
	{name: "CELLOBJECTS_LINE_BUCKET_PROBE_IDLE_S", unit: time.Second, def: 15, min: 5, max: 600,
		into: func(r *Rules) *time.Duration { return &r.Bucket.Probes.Idle }},
	{name: "CELLOBJECTS_LINE_BUCKET_REACH_MS", unit: time.Millisecond, def: 3000, min: 500, max: 30000,
		into: func(r *Rules) *time.Duration { return &r.Bucket.Reach }},
	{name: "CELLOBJECTS_LINE_BUCKET_RETRIES", def: 2, min: 0, max: 10,
		count: func(r *Rules) *int { return &r.Bucket.Retries }},
	{name: "CELLOBJECTS_LINE_BUCKET_STALL_S", unit: time.Second, def: 15, min: 1, max: 120,
		into: func(r *Rules) *time.Duration { return &r.Bucket.Stall }},
	{name: "CELLOBJECTS_LINE_BUCKET_UNACKED_S", unit: time.Second, def: 15, min: 5, max: 300, zero: true,
		into: func(r *Rules) *time.Duration { return &r.Bucket.Probes.Unacked }},
	{name: "CELLOBJECTS_LINE_CALLER_WAITS_S", unit: time.Second, def: 0, min: 1, max: 86400, zero: true,
		into: func(r *Rules) *time.Duration { return &r.Waits.CallerWaits }},
	{name: "CELLOBJECTS_LINE_ENGINE_ASK_S", unit: time.Second, def: 5, min: 1, max: 60,
		into: func(r *Rules) *time.Duration { return &r.Engine.Ask }},
	{name: "CELLOBJECTS_LINE_ENGINE_SILENT_S", unit: time.Second, def: 60, min: 10, max: 600,
		into: func(r *Rules) *time.Duration { return &r.Engine.Silent }},
	{name: "CELLOBJECTS_LINE_NOBODY_WAITS_S", unit: time.Second, def: 600, min: 30, max: 3600,
		into: func(r *Rules) *time.Duration { return &r.Waits.NobodyWaits }},
	{name: "CELLOBJECTS_LINE_ORIGIN_IDLE_S", unit: time.Second, def: 90, min: 1, max: 900,
		into: func(r *Rules) *time.Duration { return &r.Origin.Idle }},
	{name: "CELLOBJECTS_LINE_ORIGIN_LET_GO_S", unit: time.Second, def: 2, min: 1, max: 60,
		into: func(r *Rules) *time.Duration { return &r.Origin.LetGo }},
	{name: "CELLOBJECTS_LINE_ORIGIN_PING_ANSWER_S", unit: time.Second, def: 15, min: 1, max: 120,
		into: func(r *Rules) *time.Duration { return &r.Origin.PingAnswer }},
	{name: "CELLOBJECTS_LINE_ORIGIN_PING_S", unit: time.Second, def: 0, min: 30, max: 600, zero: true,
		into: func(r *Rules) *time.Duration { return &r.Origin.Ping }},
	{name: "CELLOBJECTS_LINE_ORIGIN_PROBE_COUNT", def: 3, min: 1, max: 20,
		count: func(r *Rules) *int { return &r.Origin.Probes.Count }},
	{name: "CELLOBJECTS_LINE_ORIGIN_PROBE_EVERY_S", unit: time.Second, def: 30, min: 5, max: 600,
		into: func(r *Rules) *time.Duration { return &r.Origin.Probes.Every }},
	{name: "CELLOBJECTS_LINE_ORIGIN_PROBE_IDLE_S", unit: time.Second, def: 30, min: 5, max: 600,
		into: func(r *Rules) *time.Duration { return &r.Origin.Probes.Idle }},
	{name: "CELLOBJECTS_LINE_ORIGIN_SOCKET_HANDSHAKE_S", unit: time.Second, def: 10, min: 1, max: 120,
		into: func(r *Rules) *time.Duration { return &r.Origin.Socket.Handshake }},
	{name: "CELLOBJECTS_LINE_ORIGIN_SOCKET_LINGER_S", unit: time.Second, def: 2, min: 1, max: 60,
		into: func(r *Rules) *time.Duration { return &r.Origin.Socket.Linger }},
	{name: "CELLOBJECTS_LINE_ORIGIN_SOCKET_STALL_S", unit: time.Second, def: 60, min: 10, max: 600,
		into: func(r *Rules) *time.Duration { return &r.Origin.Socket.Stall }},
	{name: "CELLOBJECTS_LINE_ORIGIN_TLS_SESSIONS", def: 64, min: 1, max: 1024,
		count: func(r *Rules) *int { return &r.Origin.Sessions }},
	{name: "CELLOBJECTS_LINE_ORIGIN_UNACKED_S", unit: time.Second, def: 60, min: 10, max: 900, zero: true,
		into: func(r *Rules) *time.Duration { return &r.Origin.Probes.Unacked }},
	{name: "CELLOBJECTS_LINE_PEER_IDLE_S", unit: time.Second, def: 30, min: 10, max: 900,
		into: func(r *Rules) *time.Duration { return &r.Peer.Idle }},
	{name: "CELLOBJECTS_LINE_PEER_PING_ANSWER_S", unit: time.Second, def: 10, min: 1, max: 60,
		into: func(r *Rules) *time.Duration { return &r.Peer.PingAnswer }},
	{name: "CELLOBJECTS_LINE_PEER_PING_S", unit: time.Second, def: 15, min: 5, max: 300,
		into: func(r *Rules) *time.Duration { return &r.Peer.Ping }},
	{name: "CELLOBJECTS_LINE_PEER_REACH_MS", unit: time.Millisecond, def: 3000, min: 500, max: 30000,
		into: func(r *Rules) *time.Duration { return &r.Peer.Reach }},
	{name: "CELLOBJECTS_LINE_VISITOR_GIVES_WAY_S", unit: time.Second, def: 10, min: 1, max: 600,
		into: func(r *Rules) *time.Duration { return &r.Visitor.GivesWay }},
	{name: "CELLOBJECTS_LINE_VISITOR_HEAD_S", unit: time.Second, def: 30, min: 1, max: 300,
		into: func(r *Rules) *time.Duration { return &r.Visitor.Head }},
	{name: "CELLOBJECTS_LINE_VISITOR_IDLE_S", unit: time.Second, def: 65, min: 1, max: 900,
		into: func(r *Rules) *time.Duration { return &r.Visitor.Idle }},
	{name: "CELLOBJECTS_LINE_VISITOR_NOT_READING_S", unit: time.Second, def: 60, min: 10, max: 600,
		into: func(r *Rules) *time.Duration { return &r.Visitor.NotReading }},
	{name: "CELLOBJECTS_LINE_VISITOR_PROBE_COUNT", def: 3, min: 1, max: 20,
		count: func(r *Rules) *int { return &r.Visitor.Probes.Count }},
	{name: "CELLOBJECTS_LINE_VISITOR_PROBE_EVERY_S", unit: time.Second, def: 15, min: 5, max: 600,
		into: func(r *Rules) *time.Duration { return &r.Visitor.Probes.Every }},
	{name: "CELLOBJECTS_LINE_VISITOR_PROBE_IDLE_S", unit: time.Second, def: 15, min: 5, max: 600,
		into: func(r *Rules) *time.Duration { return &r.Visitor.Probes.Idle }},
	{name: "CELLOBJECTS_LINE_VISITOR_SILENT_UPLOAD_S", unit: time.Second, def: 60, min: 10, max: 600,
		into: func(r *Rules) *time.Duration { return &r.Visitor.SilentUpload }},
	{name: "CELLOBJECTS_LINE_VISITOR_SOCKET_CLOSE_S", unit: time.Second, def: 2, min: 1, max: 60,
		into: func(r *Rules) *time.Duration { return &r.Visitor.Socket.Close }},
	{name: "CELLOBJECTS_LINE_VISITOR_SOCKET_FLUSH_S", unit: time.Second, def: 5, min: 1, max: 60,
		into: func(r *Rules) *time.Duration { return &r.Visitor.Socket.Flush }},
	{name: "CELLOBJECTS_LINE_VISITOR_SOCKET_UNCLAIMED_S", unit: time.Second, def: 120, min: 10, max: 900,
		into: func(r *Rules) *time.Duration { return &r.Visitor.Socket.Unclaimed }},
	{name: "CELLOBJECTS_LINE_VISITOR_UNACKED_S", unit: time.Second, def: 0, min: 10, max: 900, zero: true,
		into: func(r *Rules) *time.Duration { return &r.Visitor.Probes.Unacked }},
	{name: "CELLOBJECTS_LINE_WORKER_NOT_READING_S", unit: time.Second, def: 120, min: 10, max: 600,
		into: func(r *Rules) *time.Duration { return &r.Worker.NotReading }},
}

func Defaults() Rules {
	var r Rules
	for _, s := range table {
		s.set(&r, s.def)
	}
	return r
}

func (s setting) set(r *Rules, v uint64) {
	if s.count != nil {
		*s.count(r) = int(v)
		return
	}
	*s.into(r) = time.Duration(v) * s.unit
}

func Read(src config.Source) (Rules, error) {
	r := &config.Reader{Source: src, Words: words}
	rules := Defaults()
	for _, s := range table {
		min := s.min
		if s.zero {
			min = 0
		}
		v := r.Digits(s.name, s.def, min, s.max)
		if s.zero && v != 0 && v < s.min {
			r.Refuse(fmt.Errorf("%s must be 0 or %s, not \"%d\"", s.name, want(s), v))
			v = s.def
		}
		s.set(&rules, v)
	}
	if err := r.Err(); err != nil {
		return Defaults(), err
	}
	if err := rules.check(); err != nil {
		return Defaults(), err
	}
	return rules, nil
}

func words(bad *config.Error) error {
	for _, s := range table {
		if s.name == bad.Name {
			if s.zero {
				return fmt.Errorf("%s must be 0 or %s, not %q", bad.Name, want(s), bad.Value)
			}
			return fmt.Errorf("%s must be %s, not %q", bad.Name, want(s), bad.Value)
		}
	}
	return bad
}

func want(s setting) string {
	if s.name == "CELLOBJECTS_FETCH_TIMEOUT_S" {
		return "a positive number of seconds"
	}
	unit := map[time.Duration]string{0: "", time.Second: " of seconds", time.Millisecond: " of milliseconds"}[s.unit]
	return fmt.Sprintf("a number%s from %d to %d", unit, s.min, s.max)
}

func (r Rules) check() error {
	switch {
	case r.Engine.Silent <= r.Engine.Ask:
		return fmt.Errorf("CELLOBJECTS_LINE_ENGINE_SILENT_S (%v) must be longer than CELLOBJECTS_LINE_ENGINE_ASK_S (%v)",
			r.Engine.Silent, r.Engine.Ask)
	case r.Bucket.Ceiling < r.Bucket.Answer:
		return fmt.Errorf("CELLOBJECTS_LINE_BUCKET_CEILING_S (%v) must not be shorter than CELLOBJECTS_LINE_BUCKET_ANSWER_S (%v)",
			r.Bucket.Ceiling, r.Bucket.Answer)
	case r.Peer.Idle <= PeerLetGo:
		return fmt.Errorf("CELLOBJECTS_LINE_PEER_IDLE_S (%v) must be longer than %v", r.Peer.Idle, PeerLetGo)
	}
	for _, p := range []struct {
		name   string
		probes Probes
	}{{"CELLOBJECTS_LINE_ORIGIN_UNACKED_S", r.Origin.Probes}, {"CELLOBJECTS_LINE_VISITOR_UNACKED_S", r.Visitor.Probes}} {
		if p.probes.Unacked != 0 && p.probes.Unacked < p.probes.Idle+p.probes.Every {
			return fmt.Errorf("%s (%v) must be 0 or at least its probes' idle and interval (%v)",
				p.name, p.probes.Unacked, p.probes.Idle+p.probes.Every)
		}
	}
	return nil
}

func (b Bucket) LineProbes() Probes {
	p := b.Probes
	p.Every, p.Count = p.Idle, 9
	return p
}
