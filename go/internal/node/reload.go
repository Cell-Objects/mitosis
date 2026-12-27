package node

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/enginehost"
	"github.com/Cell-Objects/mitosis-go/go/internal/ingress"
	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
)

func (n *Node) watch(ctx context.Context) {
	var watches sync.WaitGroup
	for _, engine := range n.slots.engines {
		if engine.idle > 0 {
			watches.Go(func() { n.watchIdle(ctx, engine) })
		}
		watches.Go(func() {
			poll := func() {
				for _, slot := range engine.loadedApps() {
					if ctx.Err() != nil {
						return
					}
					if engine.idle > 0 && slot.current.Load() == nil {
						continue
					}
					engine.admission.RLock()
					if engine.idle == 0 || slot.current.Load() != nil {
						n.reloadApp(ctx, false, slot)
						slot.tried.Store(true)
					}
					engine.admission.RUnlock()
				}
			}
			if n.slots.dedicated() {
				poll()
			}
			tick := time.NewTicker(n.config.PollInterval)
			defer tick.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-tick.C:
					poll()
				}
			}
		})
	}
	watches.Wait()
}

func (n *Node) reload(ctx context.Context, force bool) (outcome ingress.Reload) {
	return n.reloadApp(ctx, force, n.first)
}
func (n *Node) reloadApp(ctx context.Context, force bool, slot *appSlot) (outcome ingress.Reload) {
	slot.reloading.Lock()
	defer slot.reloading.Unlock()
	return n.reloadLocked(ctx, force, slot)
}

func (n *Node) ensureApp(ctx context.Context, slot *appSlot) error {
	slot.process.Wake()
	instance, err := slot.process.Wait(ctx)
	if err != nil {
		return err
	}
	if g := slot.current.Load(); g != nil && g.instance == instance {
		return nil
	}
	slot.reloading.Lock()
	defer slot.reloading.Unlock()
	if g := slot.current.Load(); g != nil && g.instance == instance {
		return nil
	}
	result := n.reloadLocked(ctx, false, slot)
	if result.Outcome == "failed" {
		return errors.New(result.Error)
	}
	return nil
}

func (n *Node) reloadLocked(ctx context.Context, force bool, slot *appSlot) (outcome ingress.Reload) {
	began := time.Now()
	defer func() { traceReload(ctx, slot, force, began, outcome) }()
	pointer, err := readPointer(ctx, slot.bucket)
	if err != nil {
		slot.log.Warn("", "event", "deployment_pointer_unreadable", logline.Error(err))
		slot.log.Error("deployment did not build; the current generation keeps serving", "event", "deployment_adoption_failed",
			"version", logline.Display(""), "prefix", logline.Display(""), logline.ErrorText(logline.Chain(err)))
		return ingress.Reload{Outcome: "failed", Error: logline.Chain(err)}
	}
	current := slot.current.Load()
	if !force {
		if current != nil && current.pointer == pointer.text {
			return ingress.Reload{Outcome: "unchanged", Generation: current.id, Version: current.primary.version}
		}
		if failed := slot.failure(); failed != nil && failed.pointer == pointer.text {
			return failed.outcome
		}
	}
	fail := func(err error) ingress.Reload {
		outcome := ingress.Reload{Outcome: "failed", Version: pointer.Version, Prefix: pointer.Prefix, Error: logline.Chain(err)}
		if ctx.Err() != nil {
			return outcome
		}
		if temporary(err) {
			slot.log.Warn("a deployment could not be read; the current generation keeps serving, and the next poll tries again",
				"event", "deployment_adoption_failed", "version", logline.Display(pointer.Version), "prefix", logline.Display(pointer.Prefix),
				logline.ErrorText(logline.Chain(err)))
			return outcome
		}
		slot.loading.Lock()
		defer slot.loading.Unlock()
		failed := refusedDeployment{pointer.text, outcome}
		if slot.failed == nil || slot.failed.pointer != failed.pointer || slot.failed.outcome.Error != outcome.Error {
			slot.log.Error("deployment did not build; the current generation keeps serving", "event", "deployment_adoption_failed",
				"version", logline.Display(pointer.Version), "prefix", logline.Display(pointer.Prefix), logline.ErrorText(logline.Chain(err)))
		}
		slot.failed = &failed
		return outcome
	}
	if current != nil && slot.hostname == "" {
		if err := current.sameIDs(pointer.DeployPointer); err != nil {
			return fail(err)
		}
	}
	next, err := n.loadDeployment(ctx, slot, pointer)
	if err != nil {
		return fail(err)
	}
	slot.own(next)
	if err := warm(ctx, slot, next); err != nil {
		return fail(err)
	}
	instance, away, err := n.adopt(ctx, slot, next)
	if away != nil {
		return ingress.Reload{Outcome: "failed", Error: away.Error()}
	}
	if err != nil {
		return fail(err)
	}
	loaded := next.primary
	if current != nil && current.pointer != next.pointer {
		slot.before = current.files()
	}
	n.sweep(slot, next)
	outcome = ingress.Reload{Outcome: "adopted", Generation: slot.current.Load().id, Version: loaded.version, Prefix: loaded.prefix}
	adopted := []any{"event", "deployment_adopted", "generation", outcome.Generation, "version", outcome.Version, "prefix", outcome.Prefix}
	if len(next.scripts) > 1 {
		outcome.NewScripts = next.news(current)
		adopted = append(adopted, "new_scripts", outcome.NewScripts)
	}
	if slot.hostname != "" {
		adopted = append(adopted, "engine", instance.ID)
	}
	slot.log.Info("deployment adopted in place", adopted...)
	if n.cells != nil {
		n.cells.alarms.lookAgain()
	}
	return outcome
}

type refusedDeployment struct {
	pointer string
	outcome ingress.Reload
}

func (s *appSlot) failure() *refusedDeployment {
	s.loading.Lock()
	defer s.loading.Unlock()
	return s.failed
}

func (n *Node) adopt(ctx context.Context, slot *appSlot, d *deployment) (instance *enginehost.Instance, away, err error) {
	slot.loading.Lock()
	defer slot.loading.Unlock()
	if instance, away = slot.process.Current(); away != nil {
		return nil, away, nil
	}
	if err := n.install(ctx, slot, instance, d); err != nil {
		return nil, nil, err
	}
	slot.replica.serving(instance.ID)
	slot.failed = nil
	return instance, nil, nil
}

func (n *Node) Reload(ctx context.Context) ingress.Reload { return n.reload(ctx, true) }
