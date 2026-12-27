package deploy

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"strings"

	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/protocol"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/scope"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
	"github.com/Cell-Objects/mitosis-go/go/internal/servicebindings/scripts"
)

const fleetPointerKey = "deploy/current.json"

const commitRounds = 5

type Place struct {
	App     scope.App
	Primary bool
	Rename  string
	Replace string
	Known   bool
}

func (p Place) put(now protocol.DeployPointer, name string, deployed protocol.DeployedScript) (protocol.DeployPointer, error) {
	if p.Rename != "" {
		var err error
		if now, err = underNewName(now, p.Rename, name, deployed); err != nil {
			return now, err
		}
	}
	all, primary := now.Scripts(), now.ScriptName.UnwrapOr(name)
	if _, there := all[name]; !there {
		if p.Known && len(all) > 0 {
			return now, fmt.Errorf("the application has no script %s; it has %s. The control plane brings new versions of the scripts that are there. "+
				"To add %[1]s, deploy it once with `cellobjects deploy`, or with --rename NAME if it is one of them under a new name", name, listed(all))
		}
		if err := free(now, name); err != nil {
			return now, err
		}
	}
	switch {
	case p.Primary:
		primary = name
	case p.Replace != "":
		if p.Replace == name {
			return now, fmt.Errorf("--replace %s names the script itself. To bring a new version of %[1]s, deploy it without --replace", name)
		}
		if _, there := all[p.Replace]; !there && all[name] != deployed {
			return now, fmt.Errorf("the application has no script %s to replace; it has %s", p.Replace, listed(all))
		}
		delete(all, p.Replace)
		if primary == p.Replace {
			primary = name
		}
	}
	all[name] = deployed
	return pointerTo(now, primary, all), nil
}

func underNewName(now protocol.DeployPointer, before, after string, deployed protocol.DeployedScript) (protocol.DeployPointer, error) {
	all := now.Scripts()
	script, there := all[before]
	taken, both := all[after]
	_, left := now.IDs[after]
	_, gone := now.IDs[before]
	switch {
	case before == after:
		return now, fmt.Errorf("--rename %s names the script itself. It is the name that the script had until now", before)
	case !there && !gone && taken == deployed:
		return now, nil
	case !there:
		if gone {
			return now, fmt.Errorf("the script %s left the application, which has %s. Deploy it once more under that name, and then rename it", before, listed(all))
		}
		return now, fmt.Errorf("the application has no script %s to rename; it has %s", before, listed(all))
	case both:
		return now, fmt.Errorf("the application has a script %s already, with objects of its own, so %s cannot get that name", after, before)
	case left:
		return now, fmt.Errorf("a script %s left the application, and its objects wait for it, so %s cannot get that name. Take another one", after, before)
	case now.ID(before) != after:
		if err := free(now, after); err != nil {
			return now, err
		}
	}
	delete(all, before)
	all[after] = script
	ids := maps.Clone(now.IDs)
	if ids == nil {
		ids = map[string]string{}
	}
	delete(ids, before)
	if id := now.ID(before); id != after {
		ids[after] = id
	}
	primary := now.ScriptName.UnwrapOr("")
	if primary == before {
		primary = after
	}
	return pointerOf(primary, all, ids), nil
}

func free(now protocol.DeployPointer, name string) error {
	for _, other := range sortedKeys(now.IDs) {
		if other != name && now.IDs[other] == name {
			return fmt.Errorf("%s was the name of the script %s, whose objects are kept under it, so no other script can have it. "+
				"Take another name, or --rename %[2]s if this is that script", name, other)
		}
	}
	return nil
}

func pointerTo(now protocol.DeployPointer, primary string, all map[string]protocol.DeployedScript) protocol.DeployPointer {
	ids := map[string]string{}
	maps.Copy(ids, now.IDs)
	for name := range now.Scripts() {
		if _, stays := all[name]; !stays {
			ids[name] = now.ID(name)
		}
	}
	return pointerOf(primary, all, ids)
}

func pointerOf(primary string, all map[string]protocol.DeployedScript, ids map[string]string) protocol.DeployPointer {
	first := all[primary]
	delete(all, primary)
	return protocol.DeployPointer{
		ScriptName:   option.Some(primary),
		Version:      first.Version,
		Prefix:       first.Prefix,
		Rollout:      protocol.Rollout{Percent: 100},
		OtherScripts: all,
		IDs:          ids,
	}
}

func listed(all map[string]protocol.DeployedScript) string {
	if len(all) == 0 {
		return "none"
	}
	return strings.Join(sortedKeys(all), ", ")
}

func Commit(ctx context.Context, bucket Bucket, manifest protocol.Manifest, prefix string, place Place, upload func() error) (protocol.DeployPointer, error) {
	deployed := protocol.DeployedScript{Version: manifest.Version, Prefix: prefix}
	want := map[string]protocol.DeployedScript{}
	for _, gone := range []string{place.Rename, place.Replace} {
		if gone != "" {
			want[gone] = protocol.DeployedScript{}
		}
	}
	want[manifest.ScriptName] = deployed
	c := &commit{
		bucket: bucket, app: place.App, script: manifest.ScriptName, want: want, renames: place.Rename != "",
		manifests: map[string]protocol.Manifest{manifest.ScriptName: manifest},
		change: func(now protocol.DeployPointer) (protocol.DeployPointer, error) {
			return place.put(now, manifest.ScriptName, deployed)
		},
	}
	return c.deploy(ctx, upload)
}

func (c *commit) deploy(ctx context.Context, upload func() error) (protocol.DeployPointer, error) {
	if _, err := c.look(ctx); err != nil {
		return protocol.DeployPointer{}, err
	}
	if err := upload(); err != nil {
		return protocol.DeployPointer{}, err
	}
	return c.write(ctx)
}

func (b *Built) CheckAlone() error {
	alone := map[string]protocol.Manifest{b.ScriptName: b.Manifest}
	return scripts.Check(b.Place.App, b.ScriptName, alone, alone, func(string) string { return b.ScriptName })
}

func CheckObjects(ctx context.Context, get func(ctx context.Context, key string) outcome.Read[[]byte], place string, app scope.App, script string) error {
	if strings.Contains(app.String(), ".") {
		return nil
	}
	body, _, err := outcome.Get(get(ctx, fleetPointerKey))
	if err != nil {
		return err
	}
	own, _ := protocol.DecodeDeployPointer(body)
	same := &scripts.SameObjects{Name: cmp.Or(app.String(), own.ID(script)), Place: place}
	same.Own = withID(own, same.Name) != ""
	shared, bad := scope.AppOf(same.Name)
	if bad == nil && (same.Own || app == scope.App{}) {
		if _, same.Shared, err = outcome.Get(get(ctx, shared.Folder()+fleetPointerKey)); err != nil {
			return err
		}
	}
	if same.Own && app != (scope.App{}) || same.Shared {
		return same
	}
	return nil
}

func Remove(ctx context.Context, bucket Bucket, name string) (broken []error, err error) {
	c := &commit{bucket: traced(bucket), script: name, want: map[string]protocol.DeployedScript{name: {}}}
	id := ""
	c.change = func(now protocol.DeployPointer) (protocol.DeployPointer, error) {
		all, primary := now.Scripts(), now.ScriptName.UnwrapOr("")
		if _, there := c.first[name]; !there {
			return now, fmt.Errorf("the application has no script %s; it has %s", name, listed(all))
		}
		if id == "" {
			id = now.ID(name)
		}
		if other := withID(now, id); other != "" && other != name {
			return now, fmt.Errorf("the script %s has the name %s since a moment ago, and stays. To remove it: cellobjects delete %[2]s", name, other)
		}
		if name == primary {
			return now, fmt.Errorf("%s is the primary script of the application, the one visitors reach, and cannot be deleted. "+
				"Deploy another script as the primary first (`cellobjects deploy --primary`), or in its place (`cellobjects deploy --replace %s`)", name, name)
		}
		delete(all, name)
		return pointerTo(now, primary, all), nil
	}
	_, err = c.write(ctx)
	return c.broken, err
}

type commit struct {
	bucket    Bucket
	app       scope.App
	script    string
	renames   bool
	manifests map[string]protocol.Manifest
	want      map[string]protocol.DeployedScript
	change    func(now protocol.DeployPointer) (protocol.DeployPointer, error)

	first      map[string]protocol.DeployedScript
	read       map[string]protocol.Manifest
	broken     []error
	unanswered bool
}

type step struct {
	next    protocol.DeployPointer
	token   *string
	done    bool
	readErr error
}

func (c *commit) look(ctx context.Context) (step, error) {
	var s step
	var now protocol.DeployPointer
	body, token, found, err := outcome.GetVersion(c.bucket.Get(ctx, fleetPointerKey))
	if err != nil {
		s.readErr = fmt.Errorf("read the deploy pointer %s: %w", c.pointer(), err)
	}
	if found {
		if now, err = readPointer(body); err != nil {
			return s, fmt.Errorf("%s is not a deployment pointer: %w. Delete that object and deploy every script again, "+
				"each under the first name it had; then rename it", c.pointer(), err)
		}
		s.token = &token
	}
	if s.readErr == nil {
		if err := c.sameAsBefore(now); err != nil {
			return s, err
		}
	}
	if s.next, err = c.change(now); err != nil {
		if s.readErr != nil {
			return s, s.readErr
		}
		return s, err
	}
	s.done = bytes.Equal(protocol.Encode(s.next), protocol.Encode(now))
	if err = c.check(ctx, now, s); err != nil && s.readErr != nil {
		err = fmt.Errorf("%w; and as the first script of an application: %w", s.readErr, err)
	}
	return s, err
}

func readPointer(body []byte) (protocol.DeployPointer, error) {
	pointer, err := protocol.DecodeDeployPointer(body)
	if err == nil && pointer.ScriptName.IsNone() {
		err = errors.New("it has no `script_name`")
	}
	return pointer, err
}

func (c *commit) sameAsBefore(now protocol.DeployPointer) error {
	all := now.Scripts()
	if c.first == nil {
		c.first = all
	}
	for _, name := range sortedKeys(c.want) {
		if all[name] != c.first[name] && all[name] != c.want[name] {
			return fmt.Errorf("script %s changed in %s meanwhile. Another deploy may have landed first; run the command again", name, c.pointer())
		}
	}
	return nil
}

func (c *commit) check(ctx context.Context, now protocol.DeployPointer, s step) error {
	manifests := map[string]protocol.Manifest{}
	c.broken = nil
	all := s.next.Scripts()
	for _, name := range sortedKeys(all) {
		if ours, brought := c.manifests[name]; brought {
			manifests[name] = ours
			continue
		}
		manifest, broken, err := c.otherManifest(ctx, name, all[name])
		if err != nil {
			return err
		}
		if broken != nil {
			broken = fmt.Errorf("script %s (%s) cannot be read: %w", name, all[name].Prefix, broken)
			if len(c.manifests) > 0 && !s.done {
				return fmt.Errorf("%w; %s", broken, repair(name, now.ScriptName.UnwrapOr("")))
			}
			c.broken = append(c.broken, broken)
		}
		manifests[name] = manifest
	}
	err := scripts.Check(c.app, s.next.ScriptName.UnwrapOr(""), manifests, c.manifests, s.next.ID)
	if missing, ok := errors.AsType[*scripts.Missing](err); ok && c.script != "" {
		id := now.ID(missing.Service)
		if withID(s.next, id) != "" {
			return fmt.Errorf("script %s calls %s (service binding %s), and would not find it under its new name. Deploy %[1]s with %[4]s in that binding first: "+
				"a script is always found by its first name", missing.Script, missing.Service, missing.Binding, id)
		}
		if leaves := withID(now, id); leaves != "" {
			return fmt.Errorf("script %s still calls %s (service binding %s), so %[2]s cannot leave. Deploy %[1]s without that binding first",
				missing.Script, leaves, missing.Binding)
		}
	}
	if _, known := now.Scripts()[c.script]; !known && c.script != "" {
		return newOrRenamed(err, c.script, c.app)
	}
	return err
}

func withID(pointer protocol.DeployPointer, id string) string {
	for name := range pointer.Scripts() {
		if pointer.ID(name) == id {
			return name
		}
	}
	return ""
}

func repair(name, primary string) string {
	if name == primary {
		return "deploy " + name + " again, or put this script in its place: --replace " + name
	}
	return "deploy " + name + " again, or remove it: cellobjects delete " + name
}

func newOrRenamed(err error, script string, app scope.App) error {
	var old string
	if twice, ok := errors.AsType[*scripts.Twice](err); ok {
		if old = twice.First; old == script {
			old = twice.Second
		}
	} else if crons, ok := errors.AsType[*scripts.Crons](err); ok {
		if old = crons.Primary; old == script {
			old = crons.Script
		}
	} else if several, ok := errors.AsType[*scripts.Several](err); ok && len(several.Scripts) == 2 {
		if old = several.Scripts[0]; old == script {
			old = several.Scripts[1]
		}
	} else {
		return err
	}
	command := "cellobjects deploy --rename " + old
	if app != (scope.App{}) {
		command += " --app " + app.String()
	}
	return fmt.Errorf("%w\nIf %s is %s under a new name: %s. It keeps the objects, workflows and schedules of %[3]s.", err, script, old, command)
}

func (c *commit) otherManifest(ctx context.Context, name string, script protocol.DeployedScript) (manifest protocol.Manifest, broken, err error) {
	manifest, known := c.read[script.Prefix]
	if !known {
		key := script.Prefix + "/manifest.json"
		body, found, err := outcome.Get(c.bucket.Get(ctx, key))
		if err != nil {
			return manifest, nil, fmt.Errorf("read the manifest of the script %s: %w", name, err)
		}
		if !found {
			return manifest, errors.New("it has no manifest.json"), nil
		}
		if manifest, err = protocol.DecodeManifest(body); err != nil {
			return protocol.Manifest{}, fmt.Errorf("decode manifest.json: %w", err), nil
		}
		if c.read == nil {
			c.read = map[string]protocol.Manifest{}
		}
		c.read[script.Prefix] = manifest
	}
	if manifest.ScriptName != name {
		return protocol.Manifest{}, errors.New("its manifest.json is of the script " + quoted(manifest.ScriptName)), nil
	}
	if manifest.Version != script.Version {
		return protocol.Manifest{}, errors.New("its manifest.json is of the version " + quoted(manifest.Version)), nil
	}
	return manifest, nil, nil
}

func (c *commit) write(ctx context.Context) (protocol.DeployPointer, error) {
	pointer, err := c.rounds(ctx)
	if err != nil && c.unanswered {
		err = fmt.Errorf("%w\nA write got no answer, so the change may have landed all the same. Running the command again is safe", err)
	}
	return pointer, err
}

func (c *commit) rounds(ctx context.Context) (protocol.DeployPointer, error) {
	for range commitRounds {
		s, err := c.look(ctx)
		if err != nil || s.done {
			return s.next, err
		}
		body := protocol.EncodePretty(s.next)
		if c.renames && s.next.ID(c.script) != c.script {
			if err := c.stopOlderCommands(ctx, body); err != nil {
				return s.next, err
			}
		}
		written := c.bucket.PutCAS(ctx, fleetPointerKey, body, s.token)
		switch written.(type) {
		case outcome.Applied:
			return s.next, nil
		case outcome.Rejected:
			if s.readErr != nil {
				return s.next, s.readErr
			}
		case outcome.Ambiguous:
			c.unanswered = true
			if s.readErr != nil {
				return s.next, fmt.Errorf("%w; and create it: %w", s.readErr, outcome.WriteErr(written))
			}
		case outcome.NotApplied:
			err := outcome.WriteErr(written)
			if s.readErr != nil {
				return s.next, fmt.Errorf("%w; and create it: %w", s.readErr, err)
			}
			return s.next, fmt.Errorf("write %s: %w", c.pointer(), err)
		}
	}
	return protocol.DeployPointer{}, fmt.Errorf("%s was not written in %d tries: each time another command was faster, "+
		"or the bucket did not answer", c.pointer(), commitRounds)
}

func (c *commit) stopOlderCommands(ctx context.Context, pointer []byte) error {
	key := "deploy/" + c.script + "/current.json"
	if err := c.bucket.Put(ctx, key, pointer); err != nil {
		return fmt.Errorf("write %s: %w", key, err)
	}
	return nil
}

func (c *commit) pointer() string {
	return c.bucket.Scheme() + "://" + c.bucket.Name() + "/" + fleetPointerKey
}
