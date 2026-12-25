package assets

import (
	"errors"
	"fmt"
	"strings"

	"github.com/Cell-Objects/mitosis-go/go/internal/core/arith"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/protocol"
)

const maxFiles = 20_000

const MaxTotalBytes = 7 << 20

func validBindingName(name string) bool {
	if name == "" || len(name) > 128 || arith.IsASCIIDigit(name[0]) {
		return false
	}
	for i := 0; i < len(name); i++ {
		if c := name[i]; c != '_' && c != '$' && !arith.IsASCIIAlnum(c) {
			return false
		}
	}
	return true
}

func validateIndex(index *protocol.AssetIndex, reference protocol.AssetManifestRef) error {
	switch {
	case index.SchemaVersion != 1:
		return fmt.Errorf("unsupported asset index schema: %d", index.SchemaVersion)
	case len(index.Entries) != int(reference.FileCount):
		return errors.New("asset index file count mismatch")
	case len(index.Entries) > maxFiles:
		return errors.New("asset index exceeds the file limit")
	}
	config := &index.Config
	switch config.HTMLHandling.UnwrapOr(autoTrailingSlash) {
	case autoTrailingSlash, forceTrailingSlash, dropTrailingSlash, "none":
	default:
		return errors.New("unsupported asset HTML handling")
	}
	switch config.NotFoundHandling.UnwrapOr("none") {
	case "none", singlePageApplication, nearest404Page:
	default:
		return errors.New("unsupported asset not-found handling")
	}
	if binding, ok := config.Binding.Get(); ok && !validBindingName(binding) {
		return errors.New("invalid asset binding name")
	}
	if config.RunWorkerFirst.ByRoute {
		if err := validateWorkerFirst(config.RunWorkerFirst.Routes); err != nil {
			return err
		}
	}
	total := uint64(0)
	for path, entry := range index.Entries {
		if _, ok := protocol.AssetBlobKey(entry.Sha256); !ok || path == "/" || !isCanonicalPath(path) {
			return fmt.Errorf("invalid asset index entry: %q", path)
		}
		if contentType, ok := entry.ContentType.Get(); ok && (len(contentType) > 200 || strings.ContainsAny(contentType, "\r\n")) {
			return fmt.Errorf("invalid asset content type: %q", path)
		}
		if total+entry.Bytes < total {
			return errors.New("asset index byte count overflow")
		}
		total += entry.Bytes
	}
	if total != reference.TotalBytes {
		return errors.New("asset index total byte count mismatch")
	}
	if total > MaxTotalBytes {
		return errors.New("asset index exceeds the deployment byte limit")
	}
	return nil
}

func validateWorkerFirst(routes []string) error {
	if len(routes) == 0 || len(routes) > 100 {
		return errors.New("invalid asset worker-first route count")
	}
	positive := false
	seen := map[string]bool{}
	for _, route := range routes {
		positive = positive || strings.HasPrefix(route, "/")
		if !strings.HasPrefix(route, "/") && !strings.HasPrefix(route, "!/") || len(route) > 100 || seen[route] {
			return fmt.Errorf("invalid asset worker-first route: %q", route)
		}
		seen[route] = true
	}
	if !positive {
		return errors.New("asset worker-first routes require a positive rule")
	}
	return nil
}
