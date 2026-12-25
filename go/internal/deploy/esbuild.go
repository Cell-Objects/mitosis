package deploy

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/evanw/esbuild/pkg/api"

	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/protocol"
	"github.com/Cell-Objects/mitosis-go/go/internal/oserror"
)

const esbuildVariable = "CELLOBJECTS_ESBUILD"

var bareNodeBuiltins = []string{
	"assert", "async_hooks", "buffer", "child_process", "cluster", "constants",
	"crypto", "dgram", "diagnostics_channel", "dns", "events", "fs",
	"fs/promises", "http", "http2", "https", "inspector", "module", "net", "os",
	"path", "perf_hooks", "process", "punycode", "querystring", "readline",
	"sqlite", "stream", "string_decoder", "timers", "tls", "tty", "url", "util",
	"util/types", "v8", "vm", "worker_threads", "zlib",
}

const requireBridge = "var require = (id) => {\n" +
	"  const name = String(id);\n" +
	"  const builtin = process.getBuiltinModule(name);\n" +
	"  if (builtin === undefined) {\n" +
	"    const error = new Error(`Cannot find module '${name}'`);\n" +
	"    error.code = \"MODULE_NOT_FOUND\";\n" +
	"    throw error;\n" +
	"  }\n" +
	"  return builtin;\n" +
	"};"

type bundleConfig struct {
	define  map[string]string
	loaders map[string]loader
}

type loader uint8

const (
	loaderText loader = iota
	loaderBinary
	loaderCopy
)

func (l loader) esbuildName() string { return [...]string{"text", "binary", "copy"}[l] }

func (l loader) esbuild() api.Loader {
	return [...]api.Loader{api.LoaderText, api.LoaderBinary, api.LoaderCopy}[l]
}

func (l loader) ruleType() string { return [...]string{"Text", "Data", "CompiledWasm"}[l] }

func readBundleConfig(config map[string]any) (bundleConfig, error) {
	bundle := bundleConfig{define: map[string]string{}, loaders: map[string]loader{".wasm": loaderCopy}}
	if value, found := config["define"]; found {
		entries, ok := value.(map[string]any)
		if !ok {
			return bundle, errors.New("config `define` must be an object")
		}
		for _, key := range sortedKeys(entries) {
			text, ok := entries[key].(string)
			if !ok {
				return bundle, fmt.Errorf("config `define` value for %s must be a string", quoted(key))
			}
			if key == "" || strings.Contains(key, "=") || hasSpaceOrControl(key) {
				return bundle, errors.New("invalid `define` key: " + quoted(key))
			}
			bundle.define[key] = text
		}
	}
	value, found := config["rules"]
	if !found {
		return bundle, nil
	}
	rules, ok := value.([]any)
	if !ok {
		return bundle, errors.New("config `rules` must be an array")
	}
	for _, rule := range rules {
		if err := bundle.addRule(rule); err != nil {
			return bundle, err
		}
	}
	return bundle, nil
}

func (b *bundleConfig) addRule(value any) error {
	rule, ok := value.(map[string]any)
	if !ok {
		return errors.New("module rule must be an object with a `type` and `globs`")
	}
	if unsupported := unknownKeys(rule, "type", "globs"); len(unsupported) > 0 {
		return fmt.Errorf("module rule sets `%s`, which cellobjects does not have", unsupported[0])
	}
	kind, ok := textMember(rule, "type")
	if !ok {
		return errors.New("module rule has no `type` string")
	}
	var chosen loader
	switch kind {
	case "Text":
		chosen = loaderText
	case "Data":
		chosen = loaderBinary
	case "CompiledWasm":
		chosen = loaderCopy
	default:
		return fmt.Errorf("module rule type %s is not supported; cellobjects supports Text, Data, and CompiledWasm", quoted(kind))
	}
	globs, ok := rule["globs"].([]any)
	if !ok {
		return fmt.Errorf("module rule %s must have a `globs` array", kind)
	}
	if len(globs) == 0 {
		return fmt.Errorf("module rule %s has no globs", kind)
	}
	for _, value := range globs {
		glob, ok := value.(string)
		if !ok {
			return errors.New("module rule glob must be a string")
		}
		extension, err := ruleExtension(glob)
		if err != nil {
			return err
		}
		if previous, found := b.loaders[extension]; found && previous != chosen {
			return fmt.Errorf("two module rules claim %s: %s and %s", quoted(extension), previous.ruleType(), chosen.ruleType())
		}
		b.loaders[extension] = chosen
	}
	return nil
}

func ruleExtension(glob string) (string, error) {
	extension, found := strings.CutPrefix(glob, "**/*")
	if !found {
		extension, found = strings.CutPrefix(glob, "*")
	}
	name, dotted := strings.CutPrefix(extension, ".")
	if !found || !dotted || name == "" || strings.ContainsAny(name, `*?./\[{`) {
		return "", fmt.Errorf("module rule glob %s is not an extension match; cellobjects "+
			"supports a glob of the form `**/*.ext`", quoted(glob))
	}
	return extension, nil
}

type bundleOutput struct {
	bundle []byte
	wasm   []protocol.Module
}

func esbuildArgs(entry, outdir string, config bundleConfig) []string {
	args := []string{
		entry, "--bundle", "--format=esm", "--platform=browser", "--target=es2024",
		"--conditions=workerd,worker,browser", "--banner:js=" + requireBridge,
		"--external:node:*", "--external:cloudflare:*",
	}
	for _, specifier := range bareNodeBuiltins {
		args = append(args, "--external:"+specifier)
	}
	for _, extension := range sortedKeys(config.loaders) {
		args = append(args, "--loader:"+extension+"="+config.loaders[extension].esbuildName())
	}
	for _, key := range sortedKeys(config.define) {
		args = append(args, "--define:"+key+"="+config.define[key])
	}
	return append(args, "--outdir="+outdir, "--entry-names=index")
}

func esbuildOptions(entry, outdir string, config bundleConfig) api.BuildOptions {
	options := api.BuildOptions{
		Bundle:     true,
		Format:     api.FormatESModule,
		Platform:   api.PlatformBrowser,
		Target:     api.ES2024,
		Conditions: []string{"workerd", "worker", "browser"},
		Banner:     map[string]string{"js": requireBridge},
		External:   slices.Concat([]string{"node:*", "cloudflare:*"}, bareNodeBuiltins),
		Loader:     map[string]api.Loader{},
		Define:     config.define,
		Outdir:     outdir,
		EntryNames: "index",
	}
	for extension, loader := range config.loaders {
		options.Loader[extension] = loader.esbuild()
	}
	if out, in, found := strings.Cut(entry, "="); found {
		options.EntryPointsAdvanced = []api.EntryPoint{{InputPath: in, OutputPath: out}}
	} else {
		options.EntryPoints = []string{entry}
	}
	return options
}

func (d Deployer) runEsbuild(ctx context.Context, root, entry string, config bundleConfig) (bundleOutput, error) {
	var files map[string][]byte
	var err error
	if binary, set := d.env(esbuildVariable); set {
		files, err = d.runExternalEsbuild(ctx, binary, root, entry, config)
	} else {
		outdir := filepath.Join(os.TempDir(), "cellobjects-esbuild-output")
		files, err = d.linkedEsbuild(esbuildOptions(entry, outdir, config), root)
		if err != nil {
			err = errors.New("esbuild failed:\n" + err.Error())
		}
	}
	if err != nil {
		return bundleOutput{}, err
	}
	bundle, found := files[mainModuleName]
	if !found {
		return bundleOutput{}, errors.New("read esbuild output bundle: No such file or directory (os error 2)")
	}
	output := bundleOutput{bundle: bundle, wasm: nil}
	for _, name := range sortedKeys(files) {
		copied := slices.ContainsFunc(sortedKeys(config.loaders), func(extension string) bool {
			return config.loaders[extension] == loaderCopy && strings.HasSuffix(name, extension)
		})
		if copied && name != mainModuleName {
			output.wasm = append(output.wasm, protocol.Module{Name: name, Body: files[name]})
		}
	}
	return output, nil
}

func (d Deployer) linkedEsbuild(options api.BuildOptions, directory string) (map[string][]byte, error) {
	var err error
	if options.AbsWorkingDir, err = physicalDirectory(directory); err != nil {
		return nil, err
	}
	options.LogLevel = api.LogLevelSilent
	if paths, _ := d.env("NODE_PATH"); paths != "" {
		options.NodePaths = strings.Split(paths, ":")
	}
	result := api.Build(options)
	if len(result.Errors) > 0 {
		return nil, errors.New(esbuildMessages(result))
	}
	files := map[string][]byte{}
	for _, file := range result.OutputFiles {
		files[filepath.Base(file.Path)] = file.Contents
	}
	return files, nil
}

func physicalDirectory(directory string) (string, error) {
	if current, err := os.Getwd(); err == nil {
		here, hereErr := os.Stat(current)
		there, thereErr := os.Stat(directory)
		if hereErr == nil && thereErr == nil && os.SameFile(here, there) {
			return current, nil
		}
	}
	absolute, err := filepath.Abs(directory)
	if err != nil {
		return "", err
	}
	return filepath.EvalSymlinks(absolute)
}

func esbuildMessages(result api.BuildResult) string {
	const limit = 6
	warnings := result.Warnings[:min(len(result.Warnings), limit/2)]
	shown := result.Errors[:min(len(result.Errors), limit-len(warnings))]
	text := strings.Join(slices.Concat(
		api.FormatMessages(warnings, api.FormatMessagesOptions{Kind: api.WarningMessage}),
		api.FormatMessages(shown, api.FormatMessagesOptions{Kind: api.ErrorMessage}),
	), "")
	summary := countOf(len(result.Errors), len(shown), "error")
	if len(result.Warnings) > 0 {
		summary = countOf(len(result.Warnings), len(warnings), "warning") + " and " + summary
	}
	if len(result.Errors)+len(result.Warnings) > limit {
		summary += " shown (disable the message limit with --log-limit=0)"
	}
	return strings.TrimSpace(text + summary)
}

func countOf(count, shown int, noun string) string {
	if count != 1 {
		noun += "s"
	}
	if shown < count {
		return fmt.Sprintf("%d of %d %s", shown, count, noun)
	}
	return fmt.Sprintf("%d %s", count, noun)
}

func (d Deployer) runExternalEsbuild(ctx context.Context, binary, root, entry string, config bundleConfig) (map[string][]byte, error) {
	outdir, err := os.MkdirTemp("", "cellobjects-esbuild-")
	if err != nil {
		return nil, fmt.Errorf("create esbuild output directory: %w", oserror.Rust(err))
	}
	defer removeTemporary(ctx, outdir)
	output, err := d.runner().Run(ctx, Command{Dir: root, Name: binary, Args: esbuildArgs(entry, outdir, config)})
	if err != nil {
		if errors.Is(oserror.Rust(err), fs.ErrNotExist) {
			return nil, errors.New("esbuild not found (" + binary + ").\n" +
				"`cellobjects deploy` bundles with esbuild; install it and retry,\n" +
				"or set CELLOBJECTS_ESBUILD to its path.")
		}
		return nil, fmt.Errorf("run esbuild: %w", oserror.Rust(err))
	}
	if !output.Success {
		return nil, errors.New("esbuild failed:\n" + strings.TrimSpace(lossyText(output.Stderr)))
	}
	entries, err := os.ReadDir(outdir)
	if err != nil {
		return nil, fmt.Errorf("read esbuild output directory: %w", oserror.Rust(err))
	}
	files := map[string][]byte{}
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		path := filepath.Join(outdir, entry.Name())
		if files[entry.Name()], err = os.ReadFile(path); err != nil {
			return nil, fmt.Errorf("read wasm module %s: %w", path, oserror.Rust(err))
		}
	}
	return files, nil
}

func trimEnd(text string) string { return strings.TrimRightFunc(text, unicode.IsSpace) }

func readUnbundled(root, entry string) (bundleOutput, error) {
	path := joinPath(root, entry)
	bundle, err := os.ReadFile(path)
	if err != nil {
		return bundleOutput{}, fmt.Errorf("read entry point %s: %w", path, oserror.Rust(err))
	}
	wasm, err := collectUnbundledWasm(nil, parentPath(path), "", path)
	if err != nil {
		return bundleOutput{}, err
	}
	slices.SortStableFunc(wasm, func(a, b protocol.Module) int { return strings.Compare(a.Name, b.Name) })
	return bundleOutput{bundle: bundle, wasm: wasm}, nil
}

func collectUnbundledWasm(wasm []protocol.Module, directory, relative, entryPath string) ([]protocol.Module, error) {
	entries, err := os.ReadDir(directory)
	if err != nil {
		return nil, fmt.Errorf("read wasm directory %s: %w", directory, oserror.Rust(err))
	}
	for _, entry := range entries {
		name := entry.Name()
		path := joinPath(directory, name)
		if filepath.Clean(path) == filepath.Clean(entryPath) {
			continue
		}
		isWasm := pathExtension(name) == "wasm" || strings.HasSuffix(name, ".wasm?module")
		if !entry.IsDir() && !isWasm {
			continue
		}
		if !utf8.ValidString(name) {
			return nil, errors.New("wasm path contains a non-UTF-8 name under " + directory)
		}
		if entry.IsDir() && (name == ".git" || name == ".cellobjects" || name == ".wrangler") {
			continue
		}
		if strings.Contains(name, `\`) {
			return nil, errors.New("invalid wasm path component: " + quoted(name))
		}
		if relative != "" {
			name = relative + "/" + name
		}
		switch {
		case entry.IsDir():
			if wasm, err = collectUnbundledWasm(wasm, path, name, entryPath); err != nil {
				return nil, err
			}
		case entry.Type().IsRegular():
			body, err := os.ReadFile(path)
			if err != nil {
				return nil, fmt.Errorf("read wasm module %s: %w", path, oserror.Rust(err))
			}
			wasm = append(wasm, protocol.Module{Name: name, Body: body})
		default:
			return nil, fmt.Errorf("wasm module %s is not a regular file", path)
		}
	}
	return wasm, nil
}
