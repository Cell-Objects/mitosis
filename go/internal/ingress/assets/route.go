package assets

import (
	"net/http"
	"strings"
	"unicode/utf8"

	"github.com/Cell-Objects/mitosis-go/go/internal/core/arith"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/protocol"
)

const (
	autoTrailingSlash  = "auto-trailing-slash"
	forceTrailingSlash = "force-trailing-slash"
	dropTrailingSlash  = "drop-trailing-slash"

	singlePageApplication = "single-page-application"
	nearest404Page        = "404-page"
)

type target struct {
	status   int
	path     string
	entry    protocol.AssetEntry
	redirect string
}

func (t target) missing() bool { return t.status == 0 }

func fileTarget(path string, entry protocol.AssetEntry, status int) target {
	return target{status: status, path: path, entry: entry}
}

func route(index *protocol.AssetIndex, path string) target {
	entry, found := index.Entries[path]
	if found && !strings.HasSuffix(path, ".html") {
		return fileTarget(path, entry, http.StatusOK)
	}
	handling := index.Config.HTMLHandling.UnwrapOr(autoTrailingSlash)
	if handling == "none" {
		if found {
			return fileTarget(path, entry, http.StatusOK)
		}
		return target{}
	}
	for _, candidate := range htmlCandidates(path) {
		entry, found := index.Entries[candidate]
		if !found {
			continue
		}
		canonical := canonicalHTMLPath(candidate, handling)
		if canonical != path && answers(index, canonical) == candidate {
			return target{status: http.StatusTemporaryRedirect, redirect: canonical}
		}
		if canonical == path || candidate == path {
			return fileTarget(candidate, entry, http.StatusOK)
		}
	}
	return target{}
}

func answers(index *protocol.AssetIndex, path string) string {
	if _, found := index.Entries[path]; found {
		return path
	}
	for _, candidate := range htmlCandidates(path) {
		if _, found := index.Entries[candidate]; found {
			return candidate
		}
	}
	return ""
}

func notFound(index *protocol.AssetIndex, path string) target {
	switch index.Config.NotFoundHandling.Value {
	case singlePageApplication:
		if entry, found := index.Entries["/index.html"]; found {
			return fileTarget("/index.html", entry, http.StatusOK)
		}
	case nearest404Page:
		directory := path
		if strings.HasSuffix(path, "/") {
			directory = strings.TrimRight(path, "/")
		} else {
			directory = parent(directory)
		}
		for {
			if entry, found := index.Entries[directory+"/404.html"]; found {
				return fileTarget(directory+"/404.html", entry, http.StatusNotFound)
			}
			if directory == "" {
				break
			}
			directory = parent(directory)
		}
	}
	return target{}
}

func parent(path string) string { return path[:max(0, strings.LastIndexByte(path, '/'))] }

func htmlCandidates(path string) []string {
	switch {
	case strings.HasSuffix(path, "/index.html"):
		return []string{path, strings.TrimSuffix(path, "/index.html") + ".html"}
	case strings.HasSuffix(path, ".html"):
		return []string{path, strings.TrimSuffix(path, ".html") + "/index.html"}
	case strings.HasSuffix(path, "/index"):
		return []string{path + ".html", strings.TrimSuffix(path, "/index") + ".html"}
	case path == "/":
		return []string{"/index.html"}
	case strings.HasSuffix(path, "/"):
		return []string{path + "index.html", strings.TrimRight(path, "/") + ".html"}
	}
	return []string{path + ".html", path + "/index.html"}
}

func canonicalHTMLPath(file, handling string) string {
	if file == "/index.html" {
		return "/"
	}
	base, isIndex := strings.CutSuffix(file, "/index.html")
	if !isIndex {
		base = strings.TrimSuffix(file, ".html")
	}
	base = strings.TrimRight(base, "/")
	switch {
	case handling == forceTrailingSlash, handling == autoTrailingSlash && isIndex:
		return base + "/"
	case handling == dropTrailingSlash && base == "":
		return "/"
	}
	return base
}

func hexValue(c byte) (byte, bool) {
	switch {
	case c >= '0' && c <= '9':
		return c - '0', true
	case c|0x20 >= 'a' && c|0x20 <= 'f':
		return c | 0x20 - 'a' + 10, true
	}
	return 0, false
}

func percentDecode(text string) string {
	if strings.IndexByte(text, '%') < 0 {
		return text
	}
	decoded := make([]byte, 0, len(text))
	for i := 0; i < len(text); i++ {
		if text[i] == '%' && i+2 < len(text) {
			high, okHigh := hexValue(text[i+1])
			low, okLow := hexValue(text[i+2])
			if okHigh && okLow {
				decoded = append(decoded, high<<4|low)
				i += 2
				continue
			}
		}
		decoded = append(decoded, text[i])
	}
	return string(decoded)
}

func canonicalPath(decoded string) string { return encode(decoded, "/") }

func encode(text, keep string) string {
	const hexDigits = "0123456789ABCDEF"
	var out strings.Builder
	for i := 0; i < len(text); i++ {
		if c := text[i]; arith.IsASCIIAlnum(c) || strings.IndexByte("-._~!$&'()*+,;=:@"+keep, c) >= 0 {
			out.WriteByte(c)
		} else {
			out.Write([]byte{'%', hexDigits[c>>4], hexDigits[c&15]})
		}
	}
	return out.String()
}

func decodePath(path string) (decoded string, ok bool) {
	if !strings.HasPrefix(path, "/") || strings.ContainsAny(path, "\\\x00") {
		return "", false
	}
	decoded = percentDecode(path)
	if !utf8.ValidString(decoded) || strings.ContainsAny(decoded, "\\\x00") {
		return "", false
	}
	segments := strings.Split(decoded[1:], "/")
	for i, segment := range segments {
		if segment == "." || segment == ".." || segment == "" && i < len(segments)-1 {
			return "", false
		}
	}
	return decoded, true
}

func isCanonicalPath(path string) bool {
	decoded, ok := decodePath(path)
	return ok && decoded == path
}
