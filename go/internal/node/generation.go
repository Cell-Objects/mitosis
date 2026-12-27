package node

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/Cell-Objects/mitosis-go/go/internal/actor"
	"github.com/Cell-Objects/mitosis-go/go/internal/cellhost"
	"github.com/Cell-Objects/mitosis-go/go/internal/deploy"
	"github.com/Cell-Objects/mitosis-go/go/internal/engine/conn"
	"github.com/Cell-Objects/mitosis-go/go/internal/engine/wire"
	"github.com/Cell-Objects/mitosis-go/go/internal/enginehost"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/protocol"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/scope"
	"github.com/Cell-Objects/mitosis-go/go/internal/ingress"
	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
	"github.com/Cell-Objects/mitosis-go/go/internal/services/cron"
)

func (g *generation) setScripts(d *deployment) {
	g.pointer, g.ids, g.primary, g.scripts, g.classes = d.pointer, d.ids, d.primary, map[string]*script{}, classesOf(d)
	for _, s := range d.scripts {
		g.scripts[s.id()] = s
	}
}

func classesOf(d *deployment) map[string]*script {
	classes := map[string]*script{}
	for _, s := range d.scripts {
		for _, class := range s.worker.GetDoClasses() {
			if !scope.RuntimeClassOf(class).Shared() {
				classes[class] = s
			}
		}
	}
	classes[cron.ReservedClass] = d.primary
	return classes
}

func (g *generation) onlyClass() string {
	only := ""
	for class := range g.classes {
		if deploy.IsReservedClass(class) {
			continue
		}
		if only != "" {
			return ""
		}
		only = class
	}
	return only
}

func (d *deployment) withNames(text string) string {
	for _, s := range d.scripts {
		if rest, ours := strings.CutPrefix(text, "script "+s.id()+":"); ours {
			return "script " + s.name + ":" + rest
		}
	}
	return text
}

func (g *generation) versions() map[string]string {
	versions := map[string]string{}
	for _, s := range g.scripts {
		versions[s.name] = s.version
	}
	return versions
}

func (g *generation) sameIDs(pointer protocol.DeployPointer) error {
	there := map[string]bool{}
	for name := range pointer.Scripts() {
		there[pointer.ID(name)] = true
	}
	for _, id := range pointer.IDs {
		there[id] = true
	}
	for _, name := range slices.Sorted(maps.Keys(g.ids)) {
		id := g.ids[name]
		if id == name || there[id] {
			continue
		}
		then := "and then rename it again"
		if _, runs := pointer.Scripts()[name]; runs {
			then = "with --replace " + name
		}
		return fmt.Errorf("the objects of the script %s are kept under its first name, %s, and the pointer has lost that: they would all be empty. "+
			"A deploy command that knows nothing of renames wrote it, or somebody put an old one back. Deploy the script once under the name %[2]s, %[3]s", name, id, then)
	}
	return nil
}

func (n *Node) mayRun(cell string, engine *conn.Node, app string, generation uint64) error {
	g := n.running(engine, app, generation)
	if g == nil {
		return errNotServed
	}
	room := cellhost.RoomOf(cell)
	class, text, _ := strings.Cut(room, ":")
	mine := true
	if id, signed := scope.ParseObjectID(text); class == cron.ReservedClass {
		mine = room == cron.ReservedCell(g.primary.id())
	} else if s := g.classes[class]; s != nil && signed {
		mine = id.InNamespace(scope.NamespaceKey(s.id(), class))
	}
	if mine {
		return nil
	}
	return &conn.PeerError{Kind: wire.ErrorKind_ERROR_KIND_RUNTIME_FAILED, Message: "actor name does not match Durable Object ID for " + room}
}

func (d *deployment) news(before *generation) map[string]string {
	news := map[string]string{}
	for _, s := range d.scripts {
		if before == nil || before.scripts[s.id()] == nil || before.scripts[s.id()].prefix != s.prefix {
			news[s.name] = s.version
		}
	}
	return news
}

func (n *Node) generationChanged(slot *appSlot, id uint64, d *deployment, news map[string]string) {
	message := actor.MsgGenerationChanged{Generation: id, MaxAgeMs: n.cells.settings.deployMaxAgeMs, EagerClasses: eagerClasses(d, news)}
	err := n.cells.handle.Tell(message)
	traceGenerationChanged(message, err)
	if err != nil {
		slot.log.Error("the core did not take the new generation", "event", "generation_change_unposted", "generation", id, logline.Error(err))
	}
}

func eagerClasses(d *deployment, news map[string]string) []string {
	var eager []string
	if _, isNew := news[d.primary.name]; isNew && len(cronsOf(d.primary.worker)) > 0 {
		eager = append(eager, cron.ReservedClass)
	}
	stays := map[string]bool{}
	for _, s := range d.scripts {
		_, isNew := news[s.name]
		for _, class := range s.worker.GetDoClasses() {
			if scope.RuntimeClassOf(class).Shared() {
				stays[class] = stays[class] || !isNew
			}
		}
	}
	for _, class := range slices.Sorted(maps.Keys(stays)) {
		if !stays[class] {
			eager = append(eager, class)
		}
	}
	return eager
}

func (n *Node) install(ctx context.Context, slot *appSlot, instance *enginehost.Instance, d *deployment) error {
	slot.lastID++
	if slot.index != 0 && slot.lastID > 0xffffffff {
		return errors.New("app generation counter exhausted")
	}
	id := slot.index<<32 | slot.lastID
	n.bindRemotes(d)
	previous := slot.current.Load()
	if previous != nil {
		slot.surface.replaced(previous, previous.instance == instance)
	}
	next := n.generationOf(slot, instance, id, d)
	slot.surface.hold(next)
	disarmed := slot.index == 0 && n.disarmRemovedCrons(ctx, d)
	var err error
	if slot.hostname != "" {
		err = testRefusedApp(n.config.Getenv, slot.id)
	}
	if err == nil {
		err = install(ctx, instance, id, d)
	}
	if err != nil {
		slot.surface.drop(next.id)
		if previous != nil {
			slot.surface.resumed(previous.id)
		}
		if disarmed {
			n.rearmCrons()
		}
		var refused *conn.PeerError
		if errors.As(err, &refused) {
			return &enginehost.PermanentError{Err: err}
		}
		return err
	}
	if slot.idle > 0 && slot.deployed == nil {
		slot.activeMu.Lock()
		slot.active = append(slot.active, slot)
		slot.activeMu.Unlock()
	}
	slot.deployed = d
	n.generationChanged(slot, id, d, d.news(slot.current.Load()))
	slot.current.Store(next)
	n.cells.sockets.Replaced(func(generation uint64) bool {
		return generation>>32 == id>>32 && generation != id
	}, n.cells.settings.deployMaxAge())
	n.buckets.KeepOpenedFrom(slot.surface.oldest())
	slot.saysRefusal(d)
	return nil
}

func (slot *appSlot) saysRefusal(d *deployment) {
	if d.refusal == nil || slot.warned == d.pointer {
		return
	}
	slot.warned = d.pointer
	slot.log.Warn("the application runs as it was deployed, and `cellobjects deploy` would refuse it now",
		"event", "deployment_would_be_refused", "version", d.primary.version, logline.ErrorText(d.refusal.Error()))
}

func (n *Node) generationOf(slot *appSlot, instance *enginehost.Instance, id uint64, d *deployment) *generation {
	g := &generation{slot: slot, node: n, instance: instance, id: id, uploads: slot.uploads}
	g.setScripts(d)
	return g
}

func (n *Node) deployment() ingress.Deployment {
	for _, slot := range n.slots.ordered {
		if current := slot.current.Load(); current != nil {
			return current
		}
	}
	return nil
}

func (n *Node) generationDrained(_ context.Context, e *cellhost.Event) {
	id := e.Message.GetGenerationDrained().GetGeneration()
	slot := n.slots.ofGeneration(id)
	if slot == nil {
		return
	}
	if n.slots.dedicated() {
		g := slot.current.Load()
		if g == nil || g.instance.Node != e.Node {
			return
		}
	}
	slot.log.Info("generation drained", "event", "generation_drained", "generation", id)
	slot.surface.drained(id)
	if oldest := slot.surface.oldest(); oldest != 0 {
		n.buckets.KeepOpenedFrom(oldest)
	}
}
