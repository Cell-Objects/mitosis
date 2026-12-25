package leader

import (
	"context"
	"errors"
	"log/slog"
	"sync"

	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/parts"
)

type Replicator interface {
	Register() (unregister func(), err error)
	RequestStop()
	Abandon()
	Close(ctx context.Context) error
}

type Fragments interface{ GCFragments(ctx context.Context) }

type Follower struct {
	Store   Fragments            `required:"the copies of other nodes' saves on this disk"`
	Streams interface{ Close() } `required:"waits for the last copies to be on the disk at the stop"`
}

type Owner struct {
	clock     Clock
	log       *slog.Logger
	lead      *leading
	follower  *Follower
	following *tasks
}

type leading struct {
	manager    *Manager
	keeper     Keeper
	replicator Replicator
	unregister func()
	roots      *tasks
	fleet      bool
	started    bool
}

func NewOwner(manager *Manager, keeper Keeper, replicator Replicator, fleet bool) (*Owner, error) {
	lead := &leading{
		manager: manager, keeper: keeper, replicator: replicator,
		unregister: func() {}, roots: newTasks(), fleet: fleet,
	}
	if fleet {
		unregister, err := replicator.Register()
		if err != nil {
			return nil, err
		}
		lead.unregister = sync.OnceFunc(unregister)
	}
	return &Owner{clock: manager.Clock, log: manager.Log, lead: lead, following: newTasks()}, nil
}

func NewFollowerOwner(follower Follower, clock Clock, log *slog.Logger) *Owner {
	parts.Must(follower)
	owner := &Owner{clock: clock, log: log, following: newTasks()}
	owner.follow(follower)
	return owner
}

func (o *Owner) follow(follower Follower) {
	o.follower = &follower
	o.following.run(func() { collectFragments(o.following, o.clock, follower.Store) })
}

func (o *Owner) Start(follower *Follower) error {
	if o.lead == nil || o.lead.started || follower != nil && o.follower != nil {
		return errors.New("node-log background tasks were already started")
	}
	lead := o.lead
	lead.started = true
	lead.roots.run(func() { lead.manager.maintain(lead.roots, lead.keeper, lead.fleet) })
	if lead.fleet {
		lead.roots.run(func() { lead.manager.watchPosture(lead.roots) })
	}
	if follower != nil {
		o.follow(*follower)
	}
	return nil
}

func (o *Owner) QuiesceAndSeal(ctx context.Context) bool {
	if o.lead == nil {
		return true
	}
	o.lead.stop()
	o.lead.manager.closeGracefully(ctx, o.lead.keeper.BundlesCovered)
	if ctx.Err() != nil || o.lead.roots.join(ctx) != nil {
		o.Abandon()
		return false
	}
	return true
}

func (l *leading) stop() {
	l.roots.stop()
	l.manager.children.stop()
}

func (o *Owner) Shutdown(ctx context.Context) bool {
	o.following.stop()
	if err := o.shutdown(ctx); err != nil {
		o.log.Warn("local durability shutdown did not finish", logline.Error(err))
		o.Abandon()
		return false
	}
	return true
}

func (o *Owner) shutdown(ctx context.Context) error {
	if lead := o.lead; lead != nil {
		lead.stop()
		lead.replicator.RequestStop()
		lead.unregister()
		lead.manager.abandon()
		lead.replicator.Abandon()
		if err := lead.roots.join(ctx); err != nil {
			return err
		}
		if err := lead.manager.children.join(ctx); err != nil {
			return err
		}
		if err := lead.replicator.Close(ctx); err != nil {
			return err
		}
	}
	if err := o.cutStreams(ctx); err != nil {
		return err
	}
	return o.following.join(ctx)
}

func (o *Owner) cutStreams(ctx context.Context) error {
	if o.follower == nil {
		return nil
	}
	closed := make(chan struct{})
	go func() {
		defer close(closed)
		o.follower.Streams.Close()
	}()
	select {
	case <-closed:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (o *Owner) Abandon() {
	o.following.kill()
	if lead := o.lead; lead != nil {
		lead.roots.kill()
		lead.unregister()
		lead.manager.abandon()
		lead.manager.children.kill()
		lead.replicator.RequestStop()
		lead.replicator.Abandon()
	}
}
