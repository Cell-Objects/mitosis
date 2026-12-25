package deploy

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/Cell-Objects/mitosis-go/go/internal/policy/cellscope"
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

func (b *bindingReader) add(binding map[string]any) { b.bindings = append(b.bindings, binding) }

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
		b.durableObjects, b.serviceBindings, b.d1, b.d1Openers, b.kv, b.queues, b.workflows, b.r2, b.r2Remote, b.r2RemoteOpeners, b.workerLoaders,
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
		b.add(map[string]any{"type": "durable_object_namespace", "name": name, "class_name": class})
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
		binding := map[string]any{"type": "service", "name": name, "service": target}
		if value, found := member(entry, "entrypoint"); found {
			if binding["entrypoint"], ok = value.(string); !ok {
				return fmt.Errorf("service binding %s `entrypoint` must be a string", name)
			}
		}
		if props, found := member(entry, "props"); found {
			if _, ok := props.(map[string]any); !ok {
				return fmt.Errorf("service binding %s `props` must be an object", name)
			}
			binding["props"] = props
			b.project.serviceProps = true
		}
		b.add(binding)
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
		binding := map[string]any{"type": "d1", "name": name, "database_name": database}
		if value, found := member(entry, "database_id"); found {
			id, _ := value.(string)
			if id == "" {
				return fmt.Errorf("d1 binding %s has an invalid `database_id`", name)
			}
			binding["database_id"] = id
		}
		b.add(binding)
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
		b.add(map[string]any{"type": "kv", "name": name, "id": id})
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
	names := map[string]bool{}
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
		if !validResourceName(workflow) {
			return fmt.Errorf("invalid workflow name %s: use letters, digits, `-` and `_` "+
				"(not starting with `-`), at most 64 characters", quoted(workflow))
		}
		if names[workflow] {
			return errors.New("duplicate workflow name: " + quoted(workflow))
		}
		names[workflow] = true
		class, _ := textMember(entry, "class_name")
		if class == "" {
			return fmt.Errorf("workflow binding %s has no `class_name`", name)
		}
		if IsReservedClass(class) {
			return fmt.Errorf("workflow %s names the reserved class %s as its "+
				"`class_name`; export a WorkflowEntrypoint subclass of your own", quoted(workflow), quoted(class))
		}
		if script, ok := textMember(entry, "script_name"); ok && script != b.project.scriptName {
			return fmt.Errorf("workflow %s sets `script_name` %s; cellobjects runs a "+
				"workflow only in the script that declares it", quoted(workflow), quoted(script))
		}
		b.add(map[string]any{"type": "workflow", "name": name, "workflow_name": workflow, "class_name": class})
	}
	if len(entries) > 0 {
		if b.project.entry == nil {
			return errors.New("config declares `workflows` without `main`; a workflow needs a Worker module to export its class")
		}
		b.addRuntimeClass(WorkflowClassFor(b.project.scriptName))
		b.project.hasWorkflows = true
	}
	return nil
}

func (b *bindingReader) workerLoaders() error {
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
		if unsupported := unknownKeys(loader, "binding"); len(unsupported) > 0 {
			problem := "which is not a supported worker_loaders option"
			separator := ", "
			switch unsupported[0] {
			case "limits":
				separator, problem = "; ", "set limits in WorkerCode or getEntrypoint()"
			case "tails":
				separator, problem = "; ", "set tails in WorkerCode"
			case "allowExperimental":
				problem = "which cellobjects does not support"
			}
			return fmt.Errorf("worker loader %s sets `%s`%s%s", name, unsupported[0], separator, problem)
		}
		b.add(map[string]any{"type": "worker_loader", "name": name})
	}
	b.loaders = len(entries)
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
		b.add(map[string]any{"type": "plain_text", "name": name, "text": vars[name]})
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
			b.add(map[string]any{"type": "assets", "name": name})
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
