package deploy

import (
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"unicode"

	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/protocol"
	"github.com/Cell-Objects/mitosis-go/go/internal/oserror"
	policyline "github.com/Cell-Objects/mitosis-go/go/internal/policy/line"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
	"github.com/Cell-Objects/mitosis-go/go/internal/services/cron"
)

var supportedKeys = []string{
	"$schema", "name", "main", "compatibility_date", "compatibility_flags",
	"durable_objects", "migrations", "assets", "services", "triggers", "vars",
	"d1_databases", "kv_namespaces", "queues", "workflows", "r2_buckets",
	"d1_openers",
	"r2_remote_buckets",
	"r2_remote_openers",
	"worker_loaders", "containers", "no_bundle", "define", "rules",
	"limits",
}

const MaxCPULimitMS = 300_000

type project struct {
	scriptName     string
	noBundle       bool
	entry          *string
	bundle         bundleConfig
	assets         *projectAssets
	metadata       map[string]any
	doClasses      []string
	sqliteClasses  []string
	crons          []string
	hasWorkflows   bool
	hasKV          bool
	queueConsumers []protocol.QueueConsumerConfig
	hasQueues      bool
	serviceProps   bool
	hasR2          bool
	containers     []containerDecl
	python         *pythonCompat
}

func ResolveConfig(given *string) (string, error) {
	directory := "."
	if given != nil {
		path := *given
		info, found, err := outcome.Get(outcome.File(os.Stat(path)))
		if err != nil {
			return "", err
		}
		if !found {
			return "", errors.New("no Wrangler config or project directory at " + path)
		}
		if !info.IsDir() {
			return path, nil
		}
		directory = path
	}
	for _, candidate := range []string{"wrangler.jsonc", "wrangler.json", "wrangler.toml"} {
		path := joinPath(directory, candidate)
		_, found, err := outcome.Get(outcome.File(os.Stat(path)))
		if err != nil {
			return "", err
		}
		if found {
			if candidate == "wrangler.toml" {
				return "", errors.New("wrangler.toml is not supported; convert it to wrangler.jsonc")
			}
			return path, nil
		}
	}
	return "", errors.New("no wrangler.jsonc or wrangler.json in " + directory)
}

func readConfig(path string) (map[string]any, error) {
	source, err := readText(path)
	if err != nil {
		return nil, err
	}
	config, err := parseJSON([]byte(stripJSONC(source)))
	if err != nil {
		return nil, fmt.Errorf("parse %s: %w", path, err)
	}
	object, ok := config.(map[string]any)
	if !ok {
		return nil, errors.New(path + " is not a JSON object")
	}
	return object, nil
}

func readProject(path, root string, overrides VarOverrides, warn func(string)) (*project, error) {
	config, err := readConfig(path)
	if err != nil {
		return nil, err
	}
	if unsupported := unknownKeys(config, supportedKeys...); len(unsupported) > 0 {
		return nil, fmt.Errorf("`cellobjects deploy` does not support these config keys: %s.\n"+
			"Deploy this project with Wrangler instead, or remove them.", strings.Join(unsupported, ", "))
	}
	p := &project{}
	var ok bool
	if p.scriptName, ok = textMember(config, "name"); !ok {
		return nil, errors.New("config has no `name`")
	}
	if !validScriptName(p.scriptName) {
		return nil, fmt.Errorf("config `name` must contain 1 to %d bytes of lowercase "+
			"ASCII letters, digits, or internal hyphens: %s", maxScriptNameBytes, quoted(p.scriptName))
	}
	if err := p.readEntry(config, root); err != nil {
		return nil, err
	}
	if err := p.readAssets(config, root); err != nil {
		return nil, err
	}
	if p.sqliteClasses, err = readSqliteClasses(config); err != nil {
		return nil, err
	}
	if i := slices.IndexFunc(p.sqliteClasses, IsReservedClass); i >= 0 {
		return nil, fmt.Errorf("`%s` is a runtime class; remove it from `migrations`", p.sqliteClasses[i])
	}
	if p.crons, err = readCrons(config); err != nil {
		return nil, err
	}
	if len(p.crons) > 0 && p.entry == nil {
		return nil, errors.New("config sets `triggers.crons` without `main`; a cron trigger needs a `scheduled` handler to call")
	}
	b := bindingReader{project: p, config: config, bindings: []any{}}
	if err := b.read(overrides, warn); err != nil {
		return nil, err
	}
	p.metadata = map[string]any{"bindings": b.bindings}
	if p.entry != nil {
		p.metadata["main_module"] = mainModuleName
	}
	if assets := p.assets; assets != nil {
		p.metadata["assets"] = assets.rawMetadata
	}
	for _, key := range []string{"compatibility_date", "compatibility_flags"} {
		if value, ok := config[key]; ok {
			p.metadata[key] = value
		}
	}
	if len(p.queueConsumers) > 0 {
		if p.metadata["queue_consumers"], err = encodedList(p.queueConsumers); err != nil {
			return nil, err
		}
	}
	if len(p.crons) > 0 {
		p.metadata["crons"] = p.crons
	}
	if limits, found := config["limits"]; found {
		if p.metadata["limits"], err = readLimits(limits); err != nil {
			return nil, err
		}
	}
	if len(p.sqliteClasses) > 0 {
		p.metadata["migrations"] = map[string]any{"new_sqlite_classes": p.sqliteClasses}
	}
	p.containers, err = readContainers(config, p.doClasses, p.sqliteClasses)
	return p, err
}

func encodedList[T any](records []T) (any, error) {
	values := make([]any, 0, len(records))
	for _, record := range records {
		value, err := parseJSON(protocol.Encode(record))
		if err != nil {
			return nil, err
		}
		values = append(values, value)
	}
	return values, nil
}

func (p *project) readEntry(config map[string]any, root string) error {
	if value, found := config["main"]; found {
		text, ok := value.(string)
		if !ok {
			return errors.New("config `main` must be a string")
		}
		main, err := projectRelativePath(text, "main")
		if err != nil {
			return err
		}
		path := joinPath(root, main)
		info, err := os.Lstat(path)
		if err != nil {
			return fmt.Errorf("inspect entry point %s: %w", path, oserror.Rust(err))
		}
		if !info.Mode().IsRegular() {
			return fmt.Errorf("entry point %s is not a regular file", path)
		}
		p.entry = new(main)
	}
	if value, found := config["no_bundle"]; found {
		noBundle, ok := value.(bool)
		if !ok {
			return errors.New("config `no_bundle` must be a boolean")
		}
		p.noBundle = noBundle
	}
	if p.noBundle && p.entry == nil {
		return errors.New("config sets `no_bundle` without `main`")
	}
	if p.entry != nil && strings.HasSuffix(*p.entry, ".py") {
		if err := checkPythonEvents(config); err != nil {
			return err
		}
		compat, err := readPythonCompat(config)
		if err != nil {
			return err
		}
		p.python = new(compat)
	}
	var err error
	if p.bundle, err = readBundleConfig(config); err != nil {
		return err
	}
	if p.noBundle {
		var ignored []string
		for _, key := range []string{"define", "rules"} {
			if _, found := config[key]; found {
				ignored = append(ignored, key)
			}
		}
		if len(ignored) > 0 {
			return fmt.Errorf("config sets `no_bundle` with `%s`; those keys only change the "+
				"esbuild run, and `no_bundle` does not run esbuild", strings.Join(ignored, "` and `"))
		}
	}
	return nil
}

func (p *project) readAssets(config map[string]any, root string) error {
	if value, found := config["assets"]; found {
		assets, err := readAssetProject(value, root, config)
		if err != nil {
			return err
		}
		p.assets = new(assets)
	}
	if p.entry != nil {
		return nil
	}
	assets := p.assets
	if assets == nil {
		return errors.New("config has neither `main` nor `assets`")
	}
	if first := assets.config.RunWorkerFirst; first.ByRoute || first.All {
		return errors.New("an asset-only project cannot set `assets.run_worker_first`")
	}
	return nil
}

func readLimits(value any) (any, error) {
	limits, ok := value.(map[string]any)
	if !ok {
		return nil, errors.New("config `limits` must be an object")
	}
	keys := []string{"cpu_ms"}
	for _, key := range policyline.AppKeys() {
		keys = append(keys, key.Name)
	}
	if unsupported := unknownKeys(limits, keys...); len(unsupported) > 0 {
		return nil, fmt.Errorf("config `limits` sets unsupported keys: %s. cellobjects enforces `%s` and `%s` only",
			strings.Join(unsupported, ", "), strings.Join(keys[:len(keys)-1], "`, `"), keys[len(keys)-1])
	}
	millis := func(key string) (uint64, bool, error) {
		value, found := limits[key]
		if !found {
			return 0, false, nil
		}
		ms, ok := asUint(value)
		if !ok {
			return 0, true, fmt.Errorf("config `limits.%s` must be an integer number of milliseconds", key)
		}
		return ms, true, nil
	}
	if ms, found, err := millis("cpu_ms"); err != nil {
		return nil, err
	} else if found && (ms < 1 || ms > MaxCPULimitMS) {
		return nil, fmt.Errorf("config `limits.cpu_ms` must be between 1 and %d (workerd's 5 minute ceiling)", MaxCPULimitMS)
	}
	for _, key := range policyline.AppKeys() {
		if ms, found, err := millis(key.Name); err != nil {
			return nil, err
		} else if found && (ms < key.Min || ms > key.Max) {
			return nil, fmt.Errorf("config `limits.%s` must be between %d and %d (the range of the node's %s)", key.Name, key.Min, key.Max, key.Setting)
		}
	}
	return limits, nil
}

const alarmKey = "alarm_ms"

func needsAppLimits(metadata map[string]any) bool {
	limits, _ := metadata["limits"].(map[string]any)
	return slices.ContainsFunc(policyline.AppKeys(), func(key policyline.AppKey) bool {
		_, set := limits[key.Name]
		return set && key.Name != alarmKey
	})
}

func needsAppAlarm(metadata map[string]any) bool {
	limits, _ := metadata["limits"].(map[string]any)
	_, set := limits[alarmKey]
	return set
}

func readCrons(config map[string]any) ([]string, error) {
	value, found := config["triggers"]
	if !found {
		return nil, nil
	}
	triggers, ok := value.(map[string]any)
	if !ok {
		return nil, errors.New("config `triggers` must be an object")
	}
	if value, found = triggers["crons"]; !found {
		return nil, nil
	}
	notStrings := errors.New("config `triggers.crons` must be an array of strings")
	entries, ok := value.([]any)
	if !ok {
		return nil, notStrings
	}
	var crons []string
	for _, entry := range entries {
		expression, ok := entry.(string)
		if !ok {
			return nil, notStrings
		}
		if _, err := cron.Parse(expression); err != nil {
			return nil, err
		}
		crons = append(crons, strings.TrimSpace(expression))
	}
	return crons, nil
}

func readSqliteClasses(config map[string]any) ([]string, error) {
	value, found := config["migrations"]
	if !found {
		return nil, nil
	}
	migrations, ok := value.([]any)
	if !ok {
		return nil, errors.New("config `migrations` must be an array")
	}
	tags := map[string]bool{}
	var classes []string
	for index, value := range migrations {
		migration, ok := value.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("config `migrations[%d]` must be an object", index)
		}
		if unsupported := unknownKeys(migration, "tag", "new_sqlite_classes"); len(unsupported) > 0 {
			return nil, fmt.Errorf("`cellobjects deploy` does not support these migration keys: %s.\n"+
				"Class rename, delete, transfer, and non-SQLite migration semantics need an explicit persisted-state contract before deployment.",
				strings.Join(unsupported, ", "))
		}
		tag, _ := textMember(migration, "tag")
		if tag == "" {
			return nil, fmt.Errorf("config `migrations[%d].tag` must be a non-empty string", index)
		}
		if tags[tag] {
			return nil, errors.New("config has duplicate migration tag " + quoted(tag))
		}
		tags[tag] = true
		value, found := migration["new_sqlite_classes"]
		if !found {
			continue
		}
		introduced, ok := value.([]any)
		if !ok {
			return nil, fmt.Errorf("config `migrations[%d].new_sqlite_classes` must be an array", index)
		}
		for classIndex, value := range introduced {
			class, _ := value.(string)
			if class == "" {
				return nil, fmt.Errorf("config `migrations[%d].new_sqlite_classes[%d]` must be a non-empty string", index, classIndex)
			}
			if slices.Contains(classes, class) {
				return nil, fmt.Errorf("SQLite class %s is introduced by more than one migration", quoted(class))
			}
			classes = append(classes, class)
		}
	}
	return classes, nil
}

func projectRelativePath(value, key string) (string, error) {
	value = strings.TrimPrefix(value, "./")
	parts := strings.Split(value, "/")
	if parts[0] == "" || parts[0] == "." || slices.Contains(parts, "..") {
		return "", fmt.Errorf("config `%s` must be a path inside the project", key)
	}
	return value, nil
}

func isASCIILetter(c byte) bool { return c|0x20 >= 'a' && c|0x20 <= 'z' }
func isDigit(c byte) bool       { return c >= '0' && c <= '9' }

func every(text string, allowed func(c byte) bool) bool {
	for i := 0; i < len(text); i++ {
		if !allowed(text[i]) {
			return false
		}
	}
	return true
}

func validResourceName(name string) bool {
	return name != "" && len(name) <= 64 && name[0] != '-' && every(name, func(c byte) bool {
		return c == '_' || c == '-' || isDigit(c) || isASCIILetter(c)
	})
}

func validScriptName(name string) bool {
	return name != "" && len(name) <= maxScriptNameBytes &&
		name[0] != '-' && name[len(name)-1] != '-' &&
		every(name, func(c byte) bool { return c == '-' || isDigit(c) || c >= 'a' && c <= 'z' })
}

func validBinding(name string) bool {
	return name != "" && len(name) <= 128 && !isDigit(name[0]) && every(name, func(c byte) bool {
		return c == '_' || c == '$' || isDigit(c) || isASCIILetter(c)
	})
}

func isIdentifier(name string) bool {
	return name != "" && !isDigit(name[0]) && every(name, func(c byte) bool {
		return c == '_' || isDigit(c) || isASCIILetter(c)
	})
}

func hasSpaceOrControl(text string) bool {
	return strings.ContainsFunc(text, func(r rune) bool { return unicode.IsSpace(r) || unicode.IsControl(r) })
}
