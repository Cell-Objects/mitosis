package deploy

import (
	"context"
	_ "embed"
	"encoding/binary"
	"errors"
	"fmt"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/Cell-Objects/mitosis-go/go/internal/oserror"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
	"github.com/evanw/esbuild/pkg/api"

	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/fleetjson"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/protocol"
)

var (
	//go:embed python/shims.js
	shimsJS []byte
	//go:embed python/fatal.js
	fatalJS []byte
	//go:embed python/worker.js
	workerJS []byte
	//go:embed python/worker.py
	workerPY []byte
)

var sourceExtensions = []string{".py", ".txt", ".html", ".sql", ".bin", ".wasm"}

var skippedSourceDirectories = []string{"__pycache__", "node_modules", "python_modules", "target"}

type pythonCompat struct {
	processPthFiles               bool
	requestHeadersPreserveCommas  bool
	workflowsImplicitDependencies bool
}

func readPythonCompat(config map[string]any) (pythonCompat, error) {
	none := pythonCompat{}
	flags, err := compatibilityFlags(config)
	if err != nil {
		return none, err
	}
	has := func(flag string) bool { return slices.Contains(flags, flag) }
	date, ok := textMember(config, "compatibility_date")
	if !ok {
		return none, errors.New("Python Workers need a `compatibility_date`")
	}
	if !isDate(date) {
		return none, fmt.Errorf("compatibility_date %s must have the form YYYY-MM-DD", quoted(date))
	}
	on := func(enable, disable, since string) bool { return has(enable) || !has(disable) && date >= since }
	if !has("python_workers") {
		return none, errors.New("Python entries require the python_workers compatibility flag")
	}
	for _, flag := range []string{"python_workers_314", "python_workers_20260610", "python_workers_development"} {
		if has(flag) {
			return none, fmt.Errorf("cellobjects runs Python Workers on Pyodide %s (Python 3.13); "+
				"remove the `%s` compatibility flag", pyodideVersion, flag)
		}
	}
	if on("python_workers_314", "no_python_workers_314", "2026-09-08") {
		return none, fmt.Errorf("compatibility_date %s selects Pyodide 314 (Python 3.14) on Cloudflare, and "+
			"cellobjects runs Pyodide %s (Python 3.13); use a date before 2026-09-08 "+
			"or add the `no_python_workers_314` compatibility flag", date, pyodideVersion)
	}
	for _, required := range []struct{ enable, disable, since, behavior string }{
		{"python_workers_20250116", "no_python_workers_20250116", "2025-09-29", "Pyodide 0.28"},
		{"enable_python_external_sdk", "disable_python_external_sdk", "2026-04-21", "the vendored Workers SDK"},
		{"python_no_global_handlers", "disable_python_no_global_handlers", "2025-08-14", "`Default` entrypoint classes"},
		{"python_workers_force_new_vendor_path", "", "2025-08-11", "the `python_modules` search path"},
	} {
		if !on(required.enable, required.disable, required.since) {
			return none, fmt.Errorf("cellobjects runs Python Workers only with %s (%s); use a "+
				"compatibility_date from 2026-04-21 without opting out of it", required.behavior, required.enable)
		}
	}
	return pythonCompat{
		processPthFiles: on("python_process_pth_files", "disable_python_process_pth_files", "2026-05-26"),
		requestHeadersPreserveCommas: on("python_request_headers_preserve_commas",
			"disable_python_request_headers_preserve_commas", "2026-02-17"),
		workflowsImplicitDependencies: on("python_workflows_implicit_dependencies",
			"no_python_workflows_implicit_dependencies", "2026-02-25"),
	}, nil
}

func isDate(text string) bool {
	if len(text) != len("YYYY-MM-DD") {
		return false
	}
	for i := 0; i < len(text); i++ {
		if i == 4 || i == 7 {
			if text[i] != '-' {
				return false
			}
		} else if !isDigit(text[i]) {
			return false
		}
	}
	return true
}

func checkPythonEvents(config map[string]any) error {
	used := func(path ...string) bool {
		var value any = config
		for _, key := range path {
			value, _ = member(value, key)
		}
		switch value := value.(type) {
		case nil:
			return false
		case []any:
			return len(value) > 0
		case map[string]any:
			return len(value) > 0
		}
		return true
	}
	for _, event := range []struct {
		used bool
		what string
	}{
		{used("durable_objects", "bindings"), "Durable Objects"},
		{used("workflows"), "Workflows"},
		{used("triggers", "crons"), "Cron Triggers"},
		{used("queues", "consumers"), "Queue consumers"},
		{used("containers"), "Containers"},
	} {
		if event.used {
			return fmt.Errorf("cellobjects does not run %s in Python Workers yet; a Python Worker handles `fetch` only", event.what)
		}
	}
	for _, key := range []string{"no_bundle", "define", "rules"} {
		if used(key) && (key != "no_bundle" || config[key] == true) {
			return fmt.Errorf("Python entries do not support `%s`", key)
		}
	}
	return nil
}

func (d Deployer) buildPython(ctx context.Context, root, entry string, compat pythonCompat) (bundleOutput, map[string]any, error) {
	fail := func(err error) (bundleOutput, map[string]any, error) { return bundleOutput{}, nil, err }
	entryName := filepath.Base(entry)
	mainModule := strings.TrimSuffix(entryName, filepath.Ext(entryName))
	if !isIdentifier(mainModule) {
		return fail(fmt.Errorf("Python entry %s must be named as an importable module", entry))
	}
	files := map[string][]byte{}
	if err := collectSources(files, joinPath(root, parentPath(entry)), ""); err != nil {
		return fail(err)
	}
	sdk, err := collectPythonModules(files, joinPath(root, "python_modules"))
	if err != nil {
		return fail(err)
	}
	runtime, err := d.pythonRuntimeFiles(ctx)
	if err != nil {
		return fail(err)
	}
	sentinel, err := d.pythonRuntime().sentinel(runtime["pyodide.mjs"])
	if err != nil {
		return fail(err)
	}
	lock, err := parseJSON(runtime["pyodide-lock.json"])
	if err != nil {
		return fail(err)
	}
	info, _ := member(lock, "info")
	config, err := pythonConfigJS(sentinel, info, mainModule, compat)
	if err != nil {
		return fail(err)
	}
	packed, err := packFiles(files)
	if err != nil {
		return fail(err)
	}
	directory, err := os.MkdirTemp("", "cellobjects-python-")
	if err != nil {
		return fail(fmt.Errorf("create Python build directory: %w", oserror.Rust(err)))
	}
	defer removeTemporary(ctx, directory)
	for name, body := range map[string][]byte{
		"pyodide.asm.js":    runtime["pyodide.asm.js"],
		"pyodide.mjs":       runtime["pyodide.mjs"],
		"python_stdlib.zip": runtime["python_stdlib.zip"],
		"config.js":         config,
		"package.json":      []byte(`{"private":true,"browser":{"fs":false,"vm":false,"ws":false,"url":false,"path":false,"crypto":false,"fs/promises":false,"child_process":false}}`),
		"shims.js":          shimsJS,
		"fatal.js":          fatalJS,
		"worker.js":         workerJS,
		"worker.py":         workerPY,
		"files.bin":         packed,
	} {
		if err := os.WriteFile(filepath.Join(directory, name), body, 0o644); err != nil {
			return fail(oserror.Rust(err))
		}
	}
	bundle, err := d.runPythonEsbuild(ctx, directory)
	if err != nil {
		return fail(err)
	}
	python, _ := member(info, "python")
	abi, _ := member(info, "abi_version")
	return bundleOutput{bundle: bundle, wasm: []protocol.Module{
			{Name: "pyodide.asm.wasm", Body: runtime["pyodide.asm.wasm"]},
			{Name: "sentinel.wasm", Body: sentinel},
		}}, map[string]any{
			"pyodide": pyodideVersion, "python": python, "abi": abi, "sdk": sdk, "main_module": mainModule,
		}, nil
}

func pythonConfigJS(sentinel []byte, info any, mainModule string, compat pythonCompat) ([]byte, error) {
	lock, err := fleetjson.Marshal(map[string]any{"info": info, "packages": map[string]any{}})
	if err != nil {
		return nil, err
	}
	flags, err := fleetjson.Marshal(map[string]bool{
		"python_workers":                         true,
		"python_workers_20250116":                true,
		"enable_python_external_sdk":             true,
		"python_no_global_handlers":              true,
		"python_workers_force_new_vendor_path":   true,
		"python_process_pth_files":               compat.processPthFiles,
		"python_request_headers_preserve_commas": compat.requestHeadersPreserveCommas,
		"python_workflows_implicit_dependencies": compat.workflowsImplicitDependencies,
	})
	if err != nil {
		return nil, err
	}
	numbers := make([]string, len(sentinel))
	for i, b := range sentinel {
		numbers[i] = strconv.Itoa(int(b))
	}
	return fmt.Appendf(nil, "export const SENTINEL_BYTES = new Uint8Array([%s]);\n"+
		"export const LOCK = %s;\n"+
		"export const MAIN_MODULE = \"%s\";\n"+
		"export const COMPATIBILITY_FLAGS = %s;\n"+
		"export const PROCESS_PTH_FILES = %t;\n",
		strings.Join(numbers, ","), lock, mainModule, flags, compat.processPthFiles), nil
}

func collectSources(files map[string][]byte, directory, relative string) error {
	entries, err := os.ReadDir(directory)
	if err != nil {
		return fmt.Errorf("read Python source directory %s: %w", directory, oserror.Rust(err))
	}
	for _, entry := range entries {
		name := entry.Name()
		if !utf8.ValidString(name) {
			return errors.New("non-UTF-8 name under " + directory)
		}
		if strings.HasPrefix(name, ".") {
			continue
		}
		path := joinPath(relative, name)
		if entry.IsDir() {
			if !slices.Contains(skippedSourceDirectories, name) {
				if err := collectSources(files, joinPath(directory, name), path); err != nil {
					return err
				}
			}
			continue
		}
		if !slices.ContainsFunc(sourceExtensions, func(extension string) bool { return strings.HasSuffix(name, extension) }) {
			continue
		}
		if !entry.Type().IsRegular() {
			return fmt.Errorf("Python Worker module %s is not a regular file", path)
		}
		if files[path], err = os.ReadFile(joinPath(directory, name)); err != nil {
			return oserror.Rust(err)
		}
	}
	return nil
}

func collectPythonModules(files map[string][]byte, directory string) (map[string]any, error) {
	info, found, err := outcome.Get(outcome.File(os.Stat(joinPath(directory, "workers/__init__.py"))))
	if err != nil {
		return nil, err
	}
	if !found || !info.Mode().IsRegular() {
		return nil, fmt.Errorf("%s does not contain the Workers SDK (`workers-runtime-sdk`); run "+
			"`uv run pywrangler sync` to vendor the project's packages", directory)
	}
	vendored := map[string][]byte{}
	if err := collectVendored(vendored, directory, ""); err != nil {
		return nil, err
	}
	version, found := "", false
	for _, path := range sortedKeys(vendored) {
		name, isMetadata := strings.CutSuffix(path, ".dist-info/METADATA")
		if version, found = strings.CutPrefix(name, "workers_runtime_sdk-"); isMetadata && found && !strings.Contains(version, "/") {
			break
		}
		found = false
	}
	if !found {
		return nil, errors.New("python_modules has no workers_runtime_sdk metadata")
	}
	entrypoints, found := vendored["workers/entrypoints.py"]
	if !found {
		return nil, errors.New("python_modules is missing workers/entrypoints.py; run " +
			"`uv run pywrangler sync` to restore the Workers SDK")
	}
	for path, body := range vendored {
		files["python_modules/"+path] = body
	}
	return map[string]any{
		"package": "workers-runtime-sdk", "version": version, "entrypoints_sha256": hexDigest(entrypoints),
	}, nil
}

func collectVendored(files map[string][]byte, directory, relative string) error {
	entries, err := os.ReadDir(directory)
	if err != nil {
		return fmt.Errorf("read %s: %w", directory, oserror.Rust(err))
	}
	for _, entry := range entries {
		name := entry.Name()
		if !utf8.ValidString(name) {
			return errors.New("non-UTF-8 name under " + directory)
		}
		path := joinPath(relative, name)
		switch {
		case entry.Type()&fs.ModeSymlink != 0:
			return fmt.Errorf("python_modules/%s is a symbolic link; vendor packages as files", path)
		case entry.IsDir():
			if name != "__pycache__" {
				if err := collectVendored(files, joinPath(directory, name), path); err != nil {
					return err
				}
			}
			continue
		case !entry.Type().IsRegular():
			return fmt.Errorf("python_modules/%s is not a regular file", path)
		case strings.HasSuffix(name, ".so") || strings.Contains(name, ".so."):
			return fmt.Errorf("python_modules/%s is a compiled extension; cellobjects runs pure-Python packages only", path)
		case strings.HasSuffix(name, ".pyc"):
			continue
		}
		if files[path], err = os.ReadFile(joinPath(directory, name)); err != nil {
			return oserror.Rust(err)
		}
	}
	return nil
}

func packFiles(files map[string][]byte) ([]byte, error) {
	out := binary.LittleEndian.AppendUint32(nil, uint32(len(files)))
	for _, path := range sortedKeys(files) {
		body := files[path]
		if uint64(len(body)) > math.MaxUint32 {
			return nil, errors.New("Python bundle file is too large")
		}
		out = binary.LittleEndian.AppendUint32(out, uint32(len(path)))
		out = append(out, path...)
		out = binary.LittleEndian.AppendUint32(out, uint32(len(body)))
		out = append(out, body...)
	}
	return out, nil
}

const pythonLocation = `"https://python-runtime.invalid/"`

var pythonEsbuildArgs = []string{
	"worker.js", "--bundle", "--format=esm", "--platform=browser", "--target=es2022", "--outfile=index.js",
	"--inject:./shims.js", "--loader:.zip=binary", "--loader:.bin=binary", "--loader:.py=text",
	"--define:process=undefined", "--define:location=" + pythonLocation,
	"--external:cloudflare:*", "--external:cellobjects:python", "--external:node:*",
	"--external:./pyodide.asm.wasm", "--external:./sentinel.wasm", "--log-level=warning",
}

func pythonEsbuildOptions() api.BuildOptions {
	return api.BuildOptions{
		EntryPoints: []string{"worker.js"},
		Bundle:      true,
		Format:      api.FormatESModule,
		Platform:    api.PlatformBrowser,
		Target:      api.ES2022,
		Outfile:     mainModuleName,
		Inject:      []string{"./shims.js"},
		Loader:      map[string]api.Loader{".zip": api.LoaderBinary, ".bin": api.LoaderBinary, ".py": api.LoaderText},
		Define:      map[string]string{"process": "undefined", "location": pythonLocation},
		External: []string{
			"cloudflare:*",
			"cellobjects:python",
			"node:*",
			"./pyodide.asm.wasm", "./sentinel.wasm",
		},
		LogLevel: api.LogLevelWarning,
	}
}

func (d Deployer) runPythonEsbuild(ctx context.Context, directory string) ([]byte, error) {
	const failed = "esbuild failed on the Python Worker bundle:\n"
	binary, set := d.env(esbuildVariable)
	if !set {
		files, err := d.linkedEsbuild(pythonEsbuildOptions(), directory)
		if err != nil {
			return nil, errors.New(failed + err.Error())
		}
		return files[mainModuleName], nil
	}
	output, err := d.runner().Run(ctx, Command{Dir: directory, Name: binary, Args: pythonEsbuildArgs})
	if err != nil {
		if errors.Is(oserror.Rust(err), fs.ErrNotExist) {
			return nil, errors.New("esbuild not found (" + binary + "); install it or set CELLOBJECTS_ESBUILD")
		}
		return nil, fmt.Errorf("run esbuild: %w", oserror.Rust(err))
	}
	if !output.Success {
		return nil, errors.New(failed + strings.TrimSpace(lossyText(output.Stderr)))
	}
	bundle, err := os.ReadFile(filepath.Join(directory, mainModuleName))
	if err != nil {
		return nil, fmt.Errorf("read Python Worker bundle: %w", oserror.Rust(err))
	}
	return bundle, nil
}
