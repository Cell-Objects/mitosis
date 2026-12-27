package node

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/actor"
	"github.com/Cell-Objects/mitosis-go/go/internal/cellhost"
	callqueue "github.com/Cell-Objects/mitosis-go/go/internal/enginecalls/queue"
	"github.com/Cell-Objects/mitosis-go/go/internal/ingress/shutdown"
)

const DefaultStopBudget = 40 * time.Second

func (n *Node) stopPlan() shutdown.Plan {
	return connect(n.parts, shutdown.Plan{
		Timing: shutdown.TimingOf(n.config.StopBudget),
		Front:  n.server, Cells: leaving{n.cells.handle, n.cells.alarms, n.cells.host}, Log: n.log, Token: n.drainToken(),
		Behind: behind{n.outbound.queues, n.cells.host},
		Calls:  n.callsUnderWay, Sockets: n.cells.sockets.Hub().Len, Stderr: os.Stderr,
		Durability:  n.cells.nodeLog,
		AwaitFrames: n.cells.sockets.Hub().AwaitReleased,
	})
}

func (n *Node) stop(plan shutdown.Plan) {
	preserve := n.preserve.Load()
	n.log.Info("stopping", "event", "node_stopping", "preserve", preserve, "requests", n.server.InFlight(), "waiting", n.server.Waiting())
	plan.Preserve = preserve
	result := plan.Run()
	if !result.Drained {
		n.log.Warn("the node stops with cells it did not release", "event", "node_stopped_undrained")
	}
	n.cells.tcp.Close()
	n.host.Close()
}

func (n *Node) callsUnderWay() shutdown.Calls {
	return shutdown.Calls{
		Do: n.cells.doCalls(), Gate: n.cells.gating(),
		Service: n.outbound.services(), Asset: n.outbound.assets(), Queue: n.outbound.queues.Busy(),
	}
}

type behind struct {
	*callqueue.Dispatcher
	host *cellhost.Host
}

func (b behind) Working() int { return b.Busy() + b.host.Stats().Behind }

type leaving struct {
	handle *actor.Handle
	alarms *alarms
	host   *cellhost.Host
}

func (l leaving) StopComes() { l.host.EveryStopComes() }

const wakerReleaseLimit = 5 * time.Second

func (l leaving) ReleaseAll() {
	l.alarms.startGiveUp(wakerReleaseLimit)
	_ = l.handle.Tell(actor.MsgReleaseAll{})
}
func (l leaving) BeginPreserve() { _ = l.handle.Tell(actor.MsgBeginPreserve{}) }

func (l leaving) Status(ctx context.Context) (shutdown.Status, bool) {
	status, err := l.handle.DrainStatus(ctx)
	return shutdown.Status{
		Occupied: uint64(status.Occupied), Activating: uint64(status.Activating), Quiescing: uint64(status.Quiescing),
		Evicting: uint64(status.Evicting), Releasing: uint64(status.Releasing), Adopting: uint64(status.Adopting),
		HandedOff: status.HandedOff,
	}, err == nil
}

func (l leaving) State(ctx context.Context) string {
	snapshot, err := l.handle.Snapshot(ctx)
	if err != nil {
		if ctx.Err() != nil {
			return `{"error":"process_deadline"}`
		}
		return `{"error":"actor_stopped"}`
	}
	state, err := json.Marshal(snapshot.State)
	if err != nil {
		return fmt.Sprintf(`{"error":%q}`, err.Error())
	}
	return string(state)
}

func (n *Node) Shutdown(preserve bool) {
	n.stopOnce.Do(func() {
		n.preserve.Store(preserve)
		close(n.stopping)
	})
}
