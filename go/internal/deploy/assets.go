package deploy

import (
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"math"
	"os"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/protocol"
	assetrules "github.com/Cell-Objects/mitosis-go/go/internal/ingress/assets"
	"github.com/Cell-Objects/mitosis-go/go/internal/oserror"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/config"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
)

const (
	maxAssetFiles          = 20_000
	maxAssetDirectiveBytes = 100 << 10
	maxAssetPathBytes      = 1024
	defaultMaxFileBytes    = 25 << 20
	maxFileBytesVariable   = "CELLOBJECTS_MAX_ASSET_FILE_BYTES"
)

type projectAssets struct {
	directory   string
	config      protocol.AssetConfig
	rawMetadata map[string]any
}

type BuiltAssets struct {
	Index      []byte
	Blobs      map[string][]byte
	FileCount  uint32
	TotalBytes uint64
}

func readAssetProject(value any, root string, config map[string]any) (assets projectAssets, err error) {
	object, ok := value.(map[string]any)
	if !ok {
		return assets, errors.New("config `assets` must be an object")
	}
	if unsupported := unknownKeys(object, "directory", "binding", "html_handling", "not_found_handling", "run_worker_first"); len(unsupported) > 0 {
		return assets, errors.New("`cellobjects deploy` does not support these assets keys: " + strings.Join(unsupported, ", "))
	}
	directory, ok := textMember(object, "directory")
	if !ok {
		return assets, errors.New("config `assets.directory` must be a string")
	}
	if directory, err = projectRelativePath(directory, "assets.directory"); err != nil {
		return assets, err
	}
	assets.directory = joinPath(root, directory)
	info, err := os.Lstat(assets.directory)
	if err != nil {
		return assets, fmt.Errorf("inspect asset directory %s: %w", assets.directory, oserror.Rust(err))
	}
	if !info.IsDir() {
		return assets, fmt.Errorf("asset directory %s is not a regular directory", assets.directory)
	}

	if value, found := object["binding"]; found {
		binding, ok := value.(string)
		if !ok {
			return assets, errors.New("config `assets.binding` must be a string")
		}
		if !validBinding(binding) {
			return assets, errors.New("invalid asset binding name: " + quoted(binding))
		}
		assets.config.Binding = option.Some(binding)
	}
	if assets.config.HTMLHandling, err = assetMode(object, "html_handling", "auto-trailing-slash",
		"force-trailing-slash", "drop-trailing-slash", "none"); err != nil {
		return assets, err
	}
	if assets.config.NotFoundHandling, err = assetMode(object, "not_found_handling", "none",
		"single-page-application", "404-page"); err != nil {
		return assets, err
	}
	if value, found := object["run_worker_first"]; found {
		if assets.config.RunWorkerFirst, err = readWorkerFirst(value); err != nil {
			return assets, err
		}
	}
	if assets.config.Headers, err = outcome.Optional(readAssetDirective(assets.directory, "_headers")); err != nil {
		return assets, err
	}
	if assets.config.Redirects, err = outcome.Optional(readAssetDirective(assets.directory, "_redirects")); err != nil {
		return assets, err
	}
	if err := assetrules.CheckRules(&assets.config); err != nil {
		return assets, err
	}
	if err := readAssetCompatibility(config, &assets.config); err != nil {
		return assets, err
	}

	upload := map[string]any{}
	for _, key := range []string{"html_handling", "not_found_handling", "run_worker_first"} {
		if value, found := object[key]; found {
			upload[key] = value
		}
	}
	if headers, ok := assets.config.Headers.Get(); ok {
		upload["_headers"] = headers
	}
	if redirects, ok := assets.config.Redirects.Get(); ok {
		upload["_redirects"] = redirects
	}
	assets.rawMetadata = map[string]any{"config": upload}
	return assets, nil
}

func readAssetCompatibility(config map[string]any, into *protocol.AssetConfig) error {
	if value, found := config["compatibility_date"]; found {
		date, ok := value.(string)
		if !ok {
			return errors.New("config `compatibility_date` must be a string")
		}
		into.CompatibilityDate = option.Some(date)
	}
	flags, err := compatibilityFlags(config)
	into.CompatibilityFlags = flags
	return err
}

func compatibilityFlags(config map[string]any) ([]string, error) {
	value, found := config["compatibility_flags"]
	if !found {
		return nil, nil
	}
	entries, ok := value.([]any)
	if !ok {
		return nil, errors.New("config `compatibility_flags` must be an array")
	}
	var flags []string
	for _, entry := range entries {
		flag, ok := entry.(string)
		if !ok {
			return nil, errors.New("compatibility flags must be strings")
		}
		flags = append(flags, flag)
	}
	return flags, nil
}

func assetMode(object map[string]any, key, missing string, others ...string) (option.Opt[string], error) {
	value, found := object[key]
	if !found {
		return option.Some(missing), nil
	}
	mode, ok := value.(string)
	if !ok {
		return option.None[string](), fmt.Errorf("config `assets.%s` must be a string", key)
	}
	if mode != missing && !slices.Contains(others, mode) {
		return option.None[string](), fmt.Errorf("unsupported assets.%s value: %s", key, quoted(mode))
	}
	return option.Some(mode), nil
}

func readWorkerFirst(value any) (first protocol.RunWorkerFirst, err error) {
	if all, ok := value.(bool); ok {
		first.All = all
		return first, nil
	}
	wrongType := errors.New("config `assets.run_worker_first` must be a boolean or route list: " +
		"data did not match any variant of untagged enum RunWorkerFirst")
	entries, ok := value.([]any)
	if !ok {
		return first, wrongType
	}
	first.ByRoute = true
	for _, entry := range entries {
		route, ok := entry.(string)
		if !ok {
			return first, wrongType
		}
		first.Routes = append(first.Routes, route)
	}
	return first, checkWorkerFirstRoutes(first.Routes)
}

func checkWorkerFirstRoutes(routes []string) error {
	if len(routes) == 0 || len(routes) > 100 {
		return errors.New("asset worker-first routes must contain between 1 and 100 rules")
	}
	positive := false
	seen := map[string]bool{}
	for _, route := range routes {
		include := strings.HasPrefix(route, "/")
		if len(route) > 100 || strings.ContainsAny(route, "\\\x00") || !include && !strings.HasPrefix(route, "!/") || seen[route] {
			return errors.New("invalid asset worker-first route: " + quoted(route))
		}
		seen[route] = true
		positive = positive || include
	}
	if !positive {
		return errors.New("asset worker-first routes require a positive rule")
	}
	return nil
}

var assetSettings = []string{"_headers", "_redirects", assetsIgnoreFile}

func readAssetDirective(directory, name string) outcome.Read[string] {

	path := joinPath(directory, name)
	listed := outcome.File(os.Lstat(path))
	traceFile(path, listed)
	info, found, err := outcome.Get(listed)
	if err != nil {
		return outcome.Failed[string]{Err: fmt.Errorf("inspect %s: %w", path, oserror.Rust(err))}
	}
	if !found {
		return outcome.Absent[string]{}
	}
	if !info.Mode().IsRegular() {
		return outcome.Failed[string]{Err: fmt.Errorf("asset directive %s is not a regular file", path)}
	}
	tooLarge := fmt.Errorf("asset directive %s exceeds 100 KiB", path)
	if info.Size() > maxAssetDirectiveBytes {
		return outcome.Failed[string]{Err: tooLarge}
	}
	contents, err := readText(path)
	if err != nil {
		return outcome.Failed[string]{Err: err}
	}
	if len(contents) > maxAssetDirectiveBytes {
		return outcome.Failed[string]{Err: tooLarge}
	}
	return outcome.Found[string]{Value: contents}
}

func (d Deployer) maxAssetFileBytes() (uint64, error) {
	return config.Uint(d.source(), maxFileBytesVariable, defaultMaxFileBytes, 1, math.MaxUint64)
}

type assetFile struct{ relative, path string }

func (d Deployer) buildAssets(project projectAssets) (*BuiltAssets, error) {
	maxFileBytes, err := d.maxAssetFileBytes()
	if err != nil {
		return nil, err
	}
	files, private, err := publishedFiles(project.directory)
	if err != nil {
		return nil, err
	}
	if len(private) > 0 {
		d.warn(privateNote(project.directory, private))
	}
	slices.SortFunc(files, func(a, b assetFile) int { return strings.Compare(a.relative, b.relative) })
	if len(files) > maxAssetFiles {
		return nil, fmt.Errorf("asset directory exceeds the %d-file limit", maxAssetFiles)
	}
	entries := map[string]protocol.AssetEntry{}
	largest, largestBytes := "", uint64(0)
	built := &BuiltAssets{Index: nil, Blobs: map[string][]byte{}, FileCount: 0, TotalBytes: 0}
	for _, file := range files {
		info, err := os.Stat(file.path)
		if err != nil {
			return nil, fmt.Errorf("inspect %s: %w", file.path, oserror.Rust(err))
		}
		size := uint64(info.Size())
		path := "/" + file.relative
		if err := checkAssetFileSize(path, size, maxFileBytes); err != nil {
			return nil, err
		}
		built.TotalBytes += size
		if size > largestBytes {
			largest, largestBytes = path, size
		}
		if built.TotalBytes > assetrules.MaxTotalBytes {
			continue
		}
		body, err := os.ReadFile(file.path)
		if err != nil {
			return nil, fmt.Errorf("read %s: %w", file.path, oserror.Rust(err))
		}
		if uint64(len(body)) != size {
			return nil, errors.New("asset changed while being read: " + file.path)
		}
		digest := hexDigest(body)
		built.Blobs[digest] = body
		entries[path] = protocol.AssetEntry{Sha256: digest, Bytes: size, ContentType: assetContentType(file.path)}
	}
	if built.TotalBytes > assetrules.MaxTotalBytes {
		return nil, fmt.Errorf("the static files have %.1f MiB together, and a deployment may have %d MiB; the largest is %s with %.1f MiB",
			mib(built.TotalBytes), assetrules.MaxTotalBytes>>20, quoted(largest), mib(largestBytes))
	}
	built.FileCount = uint32(len(entries))
	index := protocol.AssetIndex{SchemaVersion: 1, Entries: entries, Config: project.config}
	built.Index = protocol.Encode(index)
	reference := protocol.AssetManifestRef{Index: "assets.json", Sha256: hexDigest(built.Index), FileCount: built.FileCount, TotalBytes: built.TotalBytes}
	return built, assetrules.CheckIndex(&index, reference)
}

func mib(bytes uint64) float64 { return float64(bytes) / (1 << 20) }

func checkAssetFileSize(path string, size, limit uint64) error {
	if size > limit {
		return fmt.Errorf("asset %s size (%d bytes) exceeds %s (%d bytes)", quoted(path), size, maxFileBytesVariable, limit)
	}
	return nil
}

func publishedFiles(directory string) (files []assetFile, private []string, err error) {
	rules, err := readIgnoreRules(directory)
	if err != nil {
		return nil, nil, err
	}
	w := assetWalk{rules: rules}
	err = w.enter(directory, "")
	return w.files, w.private, err
}

type assetWalk struct {
	rules   ignoreRules
	files   []assetFile
	private []string
}

func (w *assetWalk) enter(directory, relative string) error {
	entries, err := os.ReadDir(directory)
	if err != nil {
		return fmt.Errorf("read asset directory %s: %w", directory, oserror.Rust(err))
	}
	for _, entry := range entries {
		name := entry.Name()
		path := joinPath(directory, name)
		if !utf8.ValidString(name) {
			return errors.New("asset path contains a non-UTF-8 name under " + directory)
		}
		if relative == "" && slices.Contains(assetSettings, name) {
			continue
		}
		child := name
		if relative != "" {
			child = relative + "/" + name
		}
		if w.rules.private(child, entry.IsDir()) {
			if entry.IsDir() {
				child += "/"
			}
			w.private = append(w.private, child)
			continue
		}
		if child == "_worker.js" {
			return errors.New("refusing to publish reserved Worker source as an asset: " + path)
		}
		if strings.Contains(name, `\`) {
			return errors.New("invalid asset path component: " + quoted(name))
		}
		if len(child)+1 > maxAssetPathBytes {
			return errors.New("asset path exceeds 1024 bytes: /" + child)
		}
		if !isCanonicalAssetPath("/" + child) {
			return errors.New("asset path is not canonical: " + quoted("/"+child))
		}
		switch {
		case entry.Type()&fs.ModeSymlink != 0:
			return errors.New("asset tree contains a symbolic link: " + path)
		case entry.IsDir():
			if err := w.enter(path, child); err != nil {
				return err
			}
		case entry.Type().IsRegular():
			w.files = append(w.files, assetFile{relative: child, path: path})
		default:
			return errors.New("asset tree contains a special file: " + path)
		}
	}
	return nil
}

const maxPrivateNames = 10

func privateNote(directory string, names []string) string {
	var shown []string
	for _, name := range names[:min(len(names), maxPrivateNames)] {
		shown = append(shown, quoted(name))
	}
	list := strings.Join(shown, ", ")
	if more := len(names) - len(shown); more > 0 {
		list += fmt.Sprintf(" and %d more", more)
	}
	return "not published: " + list + ": a name that begins with a dot stays private, and so does what .assetsignore names. " +
		"To publish one of them, add the line !/NAME to " + joinPath(directory, assetsIgnoreFile)
}

func isCanonicalAssetPath(path string) bool {
	if !strings.HasPrefix(path, "/") || strings.ContainsAny(path, "\\\x00") {
		return false
	}
	for i := 0; i+2 < len(path); i++ {
		if path[i] == '%' && isHexDigit(path[i+1]) && isHexDigit(path[i+2]) {
			return false
		}
	}
	segments := strings.Split(strings.TrimSuffix(path[1:], "/"), "/")
	return path == "/" || !slices.ContainsFunc(segments, func(segment string) bool {
		return segment == "" || segment == "." || segment == ".."
	})
}

func isHexDigit(c byte) bool { return isDigit(c) || c|0x20 >= 'a' && c|0x20 <= 'f' }

var contentTypes = map[string]string{
	"html": "text/html; charset=utf-8", "htm": "text/html; charset=utf-8",
	"css": "text/css; charset=utf-8",
	"js":  "text/javascript; charset=utf-8", "mjs": "text/javascript; charset=utf-8", "cjs": "text/javascript; charset=utf-8",
	"json": "application/json; charset=utf-8", "map": "application/json; charset=utf-8",
	"txt":  "text/plain; charset=utf-8",
	"md":   "text/markdown; charset=utf-8",
	"csv":  "text/csv; charset=utf-8",
	"vtt":  "text/vtt; charset=utf-8",
	"ics":  "text/calendar; charset=utf-8",
	"yaml": "text/yaml; charset=utf-8", "yml": "text/yaml; charset=utf-8",
	"rss": "application/rss+xml", "atom": "application/atom+xml",
	"xml":         "application/xml; charset=utf-8",
	"svg":         "image/svg+xml",
	"webmanifest": "application/manifest+json; charset=utf-8",
	"wasm":        "application/wasm",
	"png":         "image/png",
	"jpg":         "image/jpeg", "jpeg": "image/jpeg",
	"gif":  "image/gif",
	"webp": "image/webp",
	"avif": "image/avif",
	"ico":  "image/x-icon",
	"bmp":  "image/bmp", "apng": "image/apng",
	"pdf":  "application/pdf",
	"woff": "font/woff", "woff2": "font/woff2", "ttf": "font/ttf", "otf": "font/otf",
	"mp3": "audio/mpeg", "m4a": "audio/mp4", "flac": "audio/flac", "wav": "audio/wav", "ogg": "audio/ogg",
	"mp4": "video/mp4", "mov": "video/quicktime", "webm": "video/webm",
	"zip": "application/zip", "gz": "application/gzip", "br": "application/octet-stream",
}

func assetContentType(path string) option.Opt[string] {
	if kind, ok := contentTypes[asciiLower(pathExtension(path))]; ok {
		return option.Some(kind)
	}
	return option.None[string]()
}

func (a *BuiltAssets) blobDigests() []string { return slices.Sorted(maps.Keys(a.Blobs)) }
