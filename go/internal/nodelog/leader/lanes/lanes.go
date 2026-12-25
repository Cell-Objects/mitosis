package lanes

import (
	"context"
	"log/slog"
	"sync"

	"github.com/Cell-Objects/mitosis-go/go/internal/logtier"
	"github.com/Cell-Objects/mitosis-go/go/internal/nodelog/leader"
	"github.com/Cell-Objects/mitosis-go/go/internal/nodelog/transport"
	"github.com/Cell-Objects/mitosis-go/go/internal/nodelog/wire"
)

type Transport struct {
	Transport transport.Transport     `required:"carries the saves to the followers"`
	Policy    *logtier.EvictionPolicy `required:"says when a follower is too slow to keep"`
	Health    *transport.Health       `required:"remembers how each follower does"`
	Log       *slog.Logger
}

var (
	_ leader.Transport = (*Transport)(nil)
	_ leader.Health    = (*transport.Health)(nil)
)

type ensemble struct {
	window *transport.StreamWindow
	lanes  []*transport.Lane
}

func (t *Transport) Open(members []leader.Member, settings leader.Settings, clock leader.Clock) leader.Lanes {
	opened := &ensemble{}
	if settings.Window > 0 {
		opened.window = transport.NewStreamWindow(settings.Window, settings.WindowBytes, len(members))
	}
	for at, member := range members {
		opened.lanes = append(opened.lanes, transport.NewLane(transport.LaneConfig{
			Member:    transport.Member(member),
			Transport: t.Transport,
			Policy:    t.Policy,
			Health:    t.Health,
			HedgeMs:   settings.HedgeMs,
			Window:    opened.window,
			Index:     at,
			Stream:    settings.Stream,
			Clock:     clock,
			Log:       t.Log,
		}))
	}
	return opened
}

func (t *Transport) Probe(ctx context.Context, member leader.Member, req *wire.AppendReq) (leader.ProbeResult, error) {
	attempt := transport.PostAppend(ctx, t.Transport, t.Policy, transport.Member(member), req, t.Log)
	switch attempt.Kind {
	case transport.AttemptAnswered:
		return leader.ProbeAnswered, nil
	case transport.AttemptIncapable:
		return leader.ProbeIncapable, attempt.Err
	case transport.AttemptFailed:
		return leader.ProbeFailed, attempt.Err
	}
	return leader.ProbeFailed, attempt.Err
}

func (e *ensemble) Submit(req *wire.AppendReq) []leader.Answer {
	answers := make([]leader.Answer, len(e.lanes))
	for at, lane := range e.lanes {
		replies := lane.Submit(req)
		answers[at] = func(ctx context.Context) leader.Reply {
			select {
			case reply := <-replies:
				return leader.Reply(reply)
			case <-ctx.Done():
				return leader.Reply{}
			}
		}
	}
	return answers
}

func (e *ensemble) Admit() bool { return e.window == nil || e.window.Admit() }

func (e *ensemble) Run(ctx context.Context, stop <-chan struct{}) {
	var running sync.WaitGroup
	defer running.Wait()
	for _, lane := range e.lanes {
		running.Go(func() { lane.Run(ctx, stop) })
	}
}

func (e *ensemble) Close() {
	for _, lane := range e.lanes {
		lane.Close()
	}
}
