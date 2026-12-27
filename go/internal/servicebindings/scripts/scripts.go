package scripts

import (
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/Cell-Objects/mitosis-go/go/internal/dynamicworkers"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/protocol"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/scope"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/cellscope"
)

func Check(app scope.App, primary string, manifests, brought map[string]protocol.Manifest, id func(name string) string) error {
	if err := CheckStart(app, primary, manifests, id); err != nil {
		return err
	}
	return CheckNames(manifests, brought)
}

func CheckStart(app scope.App, primary string, manifests map[string]protocol.Manifest, id func(name string) string) error {
	if app != (scope.App{}) {
		if err := onSharedNode(app, manifests); err != nil {
			return err
		}
	}
	there := map[string]bool{}
	for name := range manifests {
		there[id(name)] = true
	}
	owner := map[thing]string{}
	once := func(kind Kind, name, script string) error {
		if other, taken := owner[thing{kind, name}]; taken && other != script {
			return &Twice{Kind: kind, Name: name, First: other, Second: script}
		}
		owner[thing{kind, name}] = script
		return nil
	}
	for _, name := range slices.Sorted(maps.Keys(manifests)) {
		manifest := manifests[name]
		bindings := protocol.Bindings(manifest.RawMetadata)
		for _, binding := range of(bindings, protocol.BindingService, "service") {
			if !there[id(binding.target)] {
				return &Missing{Script: name, Binding: binding.name, Service: binding.target}
			}
		}
		for _, class := range manifest.DoClasses {
			if scope.RuntimeClassOf(class).Shared() {
				continue
			}
			if err := once(Class, class, name); err != nil {
				return err
			}
		}
		for _, binding := range of(bindings, protocol.BindingWorkflow, "workflow_name") {
			if err := once(Workflow, binding.target, name); err != nil {
				return err
			}
		}
		for _, consumer := range manifest.QueueConsumers {
			if err := once(Queue, consumer.Queue, name); err != nil {
				return err
			}
		}
		if len(manifest.Crons) > 0 && name != primary {
			return &Crons{Script: name, Primary: primary}
		}
	}
	return nil
}

func onSharedNode(app scope.App, manifests map[string]protocol.Manifest) error {
	if len(manifests) > 1 {
		return &Several{App: app, Scripts: slices.Sorted(maps.Keys(manifests))}
	}
	for _, manifest := range manifests {
		bindings := protocol.Bindings(manifest.RawMetadata)
		has := func(kind protocol.BindingType, members ...string) bool {
			return slices.ContainsFunc(bindings, func(b protocol.Binding) bool {
				return b.Type() == kind && !slices.ContainsFunc(members, func(name string) bool { _, ok := b.Text(name); return !ok })
			})
		}
		switch {
		case has(protocol.BindingWorkflow, "name", "workflow_name", "class_name"):
			return fmt.Errorf("dedicated app %s binds Workflows, which the engine pool does not scope to an app yet", app)
		case has(protocol.BindingWorkerLoader, "name"):
			return fmt.Errorf("dedicated app %s %w", app, dynamicworkers.ErrPool)
		case len(manifest.Crons) > 0:
			return fmt.Errorf("dedicated app %s has cron triggers, which the engine pool does not scope to an app yet", app)
		}
		for _, bucket := range of(bindings, protocol.BindingR2Bucket, "bucket_name") {
			if !scope.ValidResourceName(bucket.target) {
				return fmt.Errorf("dedicated app %s binds R2 bucket %q, which is not a valid bucket name", app, bucket.target)
			}
		}
		for _, class := range manifest.DoClasses {
			if !scope.AppClass(class) {
				return fmt.Errorf("dedicated app %s declares reserved class %s", app, class)
			}
		}
	}
	return nil
}

type Several struct {
	App     scope.App
	Scripts []string
}

func (s *Several) Error() string {
	return fmt.Sprintf("dedicated app %s has several scripts, which the engine pool does not run yet", s.App)
}

func CheckNames(manifests, brought map[string]protocol.Manifest) error {
	var d1 []database
	var class error
	for _, name := range slices.Sorted(maps.Keys(manifests)) {
		_, ours := brought[name]
		for _, c := range manifests[name].DoClasses {
			if class == nil && ours && !cellscope.ValidClass(c) {
				class = &BadClass{Script: name, Class: c}
			}
		}
		d1 = append(d1, databasesOf(name, ours, protocol.Bindings(manifests[name].RawMetadata))...)
	}
	return errors.Join(class, apart(d1))
}

type SameObjects struct {
	Name        string
	Place       string
	Own, Shared bool
}

func (s *SameObjects) Error() string {
	own, shared := "a script "+s.Name+" of the fleet's own application", "an application "+s.Name+" of a shared node"
	const why = ", because those of both are kept under that name. "
	freeOwn := "If the fleet's own application is given up with all its scripts, delete " + s.Place + "deploy/current.json"
	freeShared := "If the application of the shared node is given up, delete " + s.Place + scope.AppsFolder + s.Name + "/deploy/current.json"
	switch {
	case !s.Shared:
		return own + " is there already, and " + shared + " would change its Durable Objects" + why + "Take another name. " + freeOwn
	case !s.Own:
		return shared + " is there already, and " + own + " would change its Durable Objects" + why + "Take another name. " + freeShared
	}
	return own + " and " + shared + " change the Durable Objects of each other" + why + freeOwn + ". " + freeShared
}

type Missing struct {
	Script, Binding, Service string
}

func (m *Missing) Error() string {
	return fmt.Sprintf("script %s has a service binding %s to %s, and the application has no script %s", m.Script, m.Binding, m.Service, m.Service)
}

type BadClass struct{ Script, Class string }

func (b *BadClass) Error() string {
	if b.Class == "" {
		return fmt.Sprintf("script %s has a Durable Object binding whose `class_name` is empty", b.Script)
	}
	text := fmt.Sprintf("class %q of script %s cannot name an object: ", b.Class, b.Script)
	if len(b.Class) > cellscope.MaxClass {
		return text + fmt.Sprintf("its name takes %d bytes, and may take %d. "+
			"The code can keep the name: export it `as` a shorter one, which is then the `class_name`", len(b.Class), cellscope.MaxClass)
	}
	return text + fmt.Sprintf("use ASCII letters, digits, `_` and `$`. "+
		"The code can keep the name: `export { %s as NewName }`, and then `class_name` is NewName", b.Class)
}

type database struct {
	script, name string
	identity     string
	byName       bool
	brought      bool
}

func databasesOf(script string, brought bool, bindings []protocol.Binding) []database {
	var all []database
	for _, b := range bindings {
		if identity, byName, ok := b.D1Identity(); ok {
			name, _ := b.Text("database_name")
			all = append(all, database{script, name, identity, byName, brought})
		}
	}
	return all
}

func apart(all []database) error {
	for _, d := range all {
		for _, other := range all {
			if d.byName && !other.byName && d.identity == other.identity && d.name != other.name && (d.brought || other.brought) {
				return &OneDatabase{Name: d.name, Script: d.script, Other: other.name, OtherScript: other.script}
			}
		}
	}
	return nil
}

type OneDatabase struct {
	Name, Script, Other, OtherScript string
}

func (o *OneDatabase) Error() string {
	return fmt.Sprintf("the D1 database %q of script %s has no `database_id`, so it is kept under its name, and that is the `database_id` of "+
		"the database %q of script %s: both would be one database. If that is meant, give the first that `database_id` too, and it keeps the rows that are there. If not, give it one of its own: it is then a new, empty database",
		o.Name, o.Script, o.Other, o.OtherScript)
}

type Crons struct{ Script, Primary string }

func (c *Crons) Error() string {
	return fmt.Sprintf("script %s has cron triggers; this build runs those of the primary script only", c.Script)
}

type Kind uint8

const (
	Class Kind = iota + 1
	Workflow
	Queue
)

type thing struct {
	kind Kind
	name string
}

type Twice struct {
	Kind          Kind
	Name          string
	First, Second string
}

func (t *Twice) Error() string {
	switch t.Kind {
	case Class:
		return fmt.Sprintf("class %q is exported by %s and by %s; an application has one class of a name.", t.Name, t.First, t.Second)
	case Workflow:
		return fmt.Sprintf("workflow %q is of %s and of %s; an application has one workflow of a name.", t.Name, t.First, t.Second)
	case Queue:
		return fmt.Sprintf("queue %q is consumed by %s and by %s; a queue has one consumer.", t.Name, t.First, t.Second)
	}
	return fmt.Sprintf("%q is of %s and of %s", t.Name, t.First, t.Second)
}

type binding struct{ name, target string }

func of(bindings []protocol.Binding, kind protocol.BindingType, target string) []binding {
	var picked []binding
	for _, b := range bindings {
		name, named := b.Text("name")
		to, aimed := b.Text(target)
		if b.Type() == kind && named && aimed {
			picked = append(picked, binding{name, to})
		}
	}
	return picked
}
