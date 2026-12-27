package deploy

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/Cell-Objects/mitosis-go/go/internal/dynamicworkers"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/protocol"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/scope"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/cellscope"
	"github.com/Cell-Objects/mitosis-go/go/internal/workflows"
)

type bindingReader struct {
	project       *project
	config        map[string]any
	bindings      []any
	services      int
	r2Names       map[string]bool
	remoteBuckets []any
	loaders       int
	openers       int
}

func (b *bindingReader) add(kind protocol.BindingType, name string, members map[string]any) {
	binding := map[string]any{"type": string(kind), "name": name}
	maps.Copy(binding, members)
	b.bindings = append(b.bindings, binding)
}

func declares(metadata map[string]any, kind protocol.BindingType) bool {
	bindings, _ := metadata["bindings"].([]any)
	return slices.ContainsFunc(bindings, func(binding any) bool {
		word, _ := textMember(binding, "type")
		return word == string(kind)
	})
}

func (b *bindingReader) addRuntimeClass(class string) {
	b.project.doClasses = append(b.project.doClasses, class)
	b.project.sqliteClasses = append(b.project.sqliteClasses, class)
}

func (b *bindingReader) list(key string) ([]any, error) {
	value, found := b.config[key]
	if !found {
		return nil, nil
	}
	entries, ok := value.([]any)
	if !ok {
		return nil, fmt.Errorf("config `%s` must be an array", key)
	}
	return entries, nil
}

func (b *bindingReader) read(overrides VarOverrides, warn func(string)) error {
	for _, section := range []func() error{
		b.durableObjects, b.serviceBindings, b.d1, b.d1Openers, b.kv, b.queues, b.workflows, b.r2, b.r2Remote, b.r2RemoteOpeners,
		func() error { return b.workerLoaders(warn) },
		func() error { return b.vars(overrides, warn) },
		b.assetBinding, b.unique,
	} {
		if err := section(); err != nil {
			return err
		}
	}
	return nil
}

func (b *bindingReader) durableObjects() error {
	objects, _ := member(b.config, "durable_objects")
	declared, _ := member(objects, "bindings")
	entries, _ := declared.([]any)
	for _, entry := range entries {
		name, ok := textMember(entry, "name")
		if !ok {
			return errors.New("durable object binding has no `name`")
		}
		class, ok := textMember(entry, "class_name")
		if !ok {
			return fmt.Errorf("durable object binding %s has no `class_name`", name)
		}
		if value, found := member(entry, "script_name"); found {
			script, ok := value.(string)
			if !ok {
				return fmt.Errorf("durable object binding %s has a non-string `script_name`", name)
			}
			if script != b.project.scriptName {
				return fmt.Errorf("durable object binding %s sets `script_name` %s; cellobjects runs a "+
					"Durable Object class only in the script that declares it", name, quoted(script))
			}
		}
		b.project.doClasses = append(b.project.doClasses, class)
		b.add(protocol.BindingDurableObject, name, map[string]any{"class_name": class})
	}
	return nil
}

func (b *bindingReader) serviceBindings() error {
	entries, err := b.list("services")
	if err != nil {
		return err
	}
	for _, entry := range entries {
		name, ok := textMember(entry, "binding")
		if !ok {
			return errors.New("service binding has no `binding`")
		}
		if !validBinding(name) {
			return errors.New("invalid service binding name: " + quoted(name))
		}
		target, ok := textMember(entry, "service")
		if !ok {
			return fmt.Errorf("service binding %s has no `service`", name)
		}
		if target == "" {
			return fmt.Errorf("service binding %s has an empty `service`; name the script it calls", name)
		}
		if environment, _ := textMember(entry, "environment"); environment != "" {
			return fmt.Errorf("service binding %s has an `environment`, which cellobjects does not support. "+
				"Cloudflare reads it as the script %s-%s: write that name as the `service`", name, target, environment)
		}
		object, _ := entry.(map[string]any)
		if unsupported := unknownKeys(object, "binding", "service", "entrypoint", "props", "remote"); len(unsupported) > 0 {
			return fmt.Errorf("service binding %s has unsupported options: %s", name, strings.Join(unsupported, ", "))
		}
		binding := map[string]any{"service": target}
		if value, found := member(entry, "entrypoint"); found {
			if binding["entrypoint"], ok = value.(string); !ok {
				return fmt.Errorf("service binding %s `entrypoint` must be a string", name)
			}
			if value == "" {
				return fmt.Errorf("service binding %s has an empty `entrypoint`; name an export of the script, or leave it out for the default one", name)
			}
		}
		if props, found := member(entry, "props"); found {
			if _, ok := props.(map[string]any); !ok {
				return fmt.Errorf("service binding %s `props` must be an object", name)
			}
			binding["props"] = props
			b.project.serviceProps = true
		}
		b.add(protocol.BindingService, name, binding)
		b.services++
	}
	return nil
}

func (b *bindingReader) d1() error {
	entries, err := b.list("d1_databases")
	if err != nil {
		return err
	}
	if i := slices.IndexFunc(b.project.doClasses, IsReservedClass); i >= 0 {
		return fmt.Errorf("`%s` is a runtime class; rename the Durable Object class", b.project.doClasses[i])
	}
	for _, entry := range entries {
		name, ok := textMember(entry, "binding")
		if !ok {
			return errors.New("d1 database has no `binding`")
		}
		if !validBinding(name) {
			return errors.New("invalid d1 binding name: " + quoted(name))
		}
		database, ok := textMember(entry, "database_name")
		if !ok {
			return fmt.Errorf("d1 binding %s has no `database_name`; cellobjects uses the name to select the database from the CLI", name)
		}
		if database == "" {
			return fmt.Errorf("d1 binding %s has an empty `database_name`", name)
		}
		binding := map[string]any{"database_name": database}
		if value, found := member(entry, "database_id"); found {
			id, _ := value.(string)
			if id == "" {
				return fmt.Errorf("d1 binding %s has an invalid `database_id`", name)
			}
			binding["database_id"] = id
		}
		b.add(protocol.BindingD1, name, binding)
	}
	if len(entries) > 0 {
		b.addRuntimeClass(D1Class)
	}
	return nil
}

func (b *bindingReader) kv() error {
	entries, err := b.list("kv_namespaces")
	if err != nil {
		return err
	}
	ids := map[string]bool{}
	for _, entry := range entries {
		object, _ := entry.(map[string]any)
		if unsupported := unknownKeys(object, "binding", "id", "preview_id"); len(unsupported) > 0 {
			return fmt.Errorf("kv namespace declares `%s`, which cellobjects does not model; "+
				"cellobjects models `binding`, `id`, and `preview_id`", unsupported[0])
		}
		name, ok := textMember(entry, "binding")
		if !ok {
			return errors.New("kv namespace has no `binding`")
		}
		if !validBinding(name) {
			return errors.New("invalid kv binding name: " + quoted(name))
		}
		id, ok := textMember(entry, "id")
		if !ok {
			return fmt.Errorf("kv binding %s has no `id`; cellobjects uses the id as the "+
				"namespace identity, so any stable string serves", name)
		}
		if id == "" {
			return fmt.Errorf("kv binding %s has an empty `id`", name)
		}
		if !cellscope.ValidCellScope(id) {
			return fmt.Errorf("kv binding %s has an `id` that cannot name a cell: %s; "+
				"use ASCII letters, digits, and `_ - . : $`", name, quoted(id))
		}
		if ids[id] {
			return errors.New("duplicate kv namespace id: " + quoted(id))
		}
		ids[id] = true
		b.add(protocol.BindingKV, name, map[string]any{"id": id})
	}
	if len(entries) > 0 {
		b.addRuntimeClass(KVClass)
		b.project.hasKV = true
	}
	return nil
}

func (b *bindingReader) workflows() error {
	entries, err := b.list("workflows")
	if err != nil {
		return err
	}
	var bindings []workflows.Binding
	for _, entry := range entries {
		object, _ := entry.(map[string]any)
		if unsupported := unknownKeys(object, "name", "binding", "class_name", "script_name"); len(unsupported) > 0 {
			return fmt.Errorf("`cellobjects deploy` does not support these workflow keys: %s.\n"+
				"cellobjects models `name`, `binding`, `class_name`, and `script_name`; "+
				"remove the rest (`schedules` included).", strings.Join(unsupported, ", "))
		}
		name, ok := textMember(entry, "binding")
		if !ok {
			return errors.New("workflow has no `binding`")
		}
		if !validBinding(name) {
			return errors.New("invalid workflow binding name: " + quoted(name))
		}
		workflow, ok := textMember(entry, "name")
		if !ok {
			return fmt.Errorf("workflow binding %s has no `name`", name)
		}
		if !scope.ValidResourceName(workflow) {
			return fmt.Errorf("invalid workflow name %s: use letters, digits, `-` and `_` "+
				"(not starting with `-`), at most 64 characters", quoted(workflow))
		}
		class, _ := textMember(entry, "class_name")
		if IsReservedClass(class) {
			return fmt.Errorf("workflow %s names the reserved class %s as its "+
				"`class_name`; export a WorkflowEntrypoint subclass of your own", quoted(workflow), quoted(class))
		}
		if script, ok := textMember(entry, "script_name"); ok && script != b.project.scriptName {
			return fmt.Errorf("workflow %s sets `script_name` %s; cellobjects runs a "+
				"workflow only in the script that declares it", quoted(workflow), quoted(script))
		}
		bindings = append(bindings, workflows.Binding{Name: name, Workflow: workflow, Class: class})
	}
	if err := workflows.Check(bindings); err != nil {
		return err
	}
	for _, w := range bindings {
		b.add(protocol.BindingWorkflow, w.Name, map[string]any{"workflow_name": w.Workflow, "class_name": w.Class})
	}
	if len(bindings) > 0 {
		if b.project.entry == nil {
			return workflows.ErrNoWorker
		}
		b.addRuntimeClass(workflows.ClassOf(b.project.scriptName))
		b.project.hasWorkflows = true
	}
	return nil
}

func (b *bindingReader) workerLoaders(warn func(string)) error {
	entries, err := b.list("worker_loaders")
	if err != nil {
		return err
	}
	for _, entry := range entries {
		loader, ok := entry.(map[string]any)
		if !ok {
			return errors.New("worker loader must be an object with a `binding` name")
		}
		value, found := loader["binding"]
		if !found {
			return errors.New("worker loader has no `binding` name")
		}
		name, ok := value.(string)
		if !ok {
			return errors.New("worker loader `binding` must be a string")
		}
		if !validBinding(name) {
			return errors.New("invalid worker loader binding name: " + quoted(name))
		}
		if err := dynamicworkers.Check(name, unknownKeys(loader, "binding")); err != nil {
			return err
		}
		b.add(protocol.BindingWorkerLoader, name, nil)
	}
	if b.loaders = len(entries); b.loaders > 0 {
		warn(dynamicworkers.WhoseCode)
	}
	return nil
}

func (b *bindingReader) vars(overrides VarOverrides, warn func(string)) error {
	vars := map[string]string{}
	if value, found := b.config["vars"]; found {
		object, ok := value.(map[string]any)
		if !ok {
			return errors.New("config `vars` must be an object")
		}
		for _, name := range sortedKeys(object) {
			if vars[name], ok = object[name].(string); !ok {
				return fmt.Errorf("var binding %s must be a string", name)
			}
		}
	}
	if b.project.entry == nil {
		return nil
	}
	b.override(vars, overrides, warn)
	if err := checkR2Credentials(b.remoteBuckets, vars); err != nil {
		return err
	}
	for _, name := range sortedKeys(vars) {
		if !validBinding(name) {
			return errors.New("invalid var binding name: " + quoted(name))
		}
		b.add(protocol.BindingPlainText, name, map[string]any{"text": vars[name]})
	}
	return nil
}

func (b *bindingReader) override(vars map[string]string, overrides VarOverrides, warn func(string)) {
	taken := map[string]bool{}
	for _, binding := range b.bindings {
		name, _ := textMember(binding, "name")
		taken[name] = true
	}
	if assets := b.project.assets; assets != nil {
		if name, ok := assets.config.Binding.Get(); ok {
			taken[name] = true
		}
	}
	for _, name := range sortedKeys(overrides.Entries) {
		if overrides.Source == VarsDotEnv {
			if !validBinding(name) {
				warn("warning: skipped the dotenv entry " + quoted(name) + ", which is not a valid binding name")
				continue
			}
			if taken[name] {
				warn("warning: skipped the dotenv entry " + quoted(name) + ", whose name another binding uses")
				continue
			}
		}
		vars[name] = overrides.Entries[name]
	}
}

func (b *bindingReader) assetBinding() error {
	p := b.project
	if p.entry == nil && (len(p.doClasses) > 0 || len(p.sqliteClasses) > 0 || b.services > 0 ||
		len(b.r2Names) > 0 || len(b.remoteBuckets) > 0 || b.loaders > 0 || b.openers > 0) {
		return errors.New("an asset-only project cannot declare Worker bindings")
	}
	if assets := p.assets; assets != nil {
		if name, ok := assets.config.Binding.Get(); ok {
			b.add(protocol.BindingAssets, name, nil)
		}
	}
	return nil
}

func (b *bindingReader) unique() error {
	kinds := map[string]string{}
	for _, binding := range b.bindings {
		name, _ := textMember(binding, "name")
		kind, _ := textMember(binding, "type")
		if previous, found := kinds[name]; found {
			return fmt.Errorf("binding name %s is declared by both a %s and a %s "+
				"binding; every name in `env` must be unique", quoted(name), previous, kind)
		}
		kinds[name] = kind
	}
	return nil
}
