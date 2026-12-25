package requesturl

import (
	"net/http"
	"strings"

	"github.com/Cell-Objects/mitosis-go/go/internal/policy/httpauth"
)

const fallbackHost = "cellobjects.local"

type Builder struct {
	TrustForwarded bool
	ParsesAsURL    func(url string) bool `required:"judges an address by the web's rules"`
}

func (b *Builder) wellFormed(host string) bool {
	switch httpauth.AuthorityDecision(host) {
	case httpauth.AuthorityUse:
		return true
	case httpauth.AuthorityNeedsURLParser:
		return b.ParsesAsURL("http://" + host + "/")
	case httpauth.AuthorityReject:
		return false
	}
	return false
}

func text(value string) string {
	for i := 0; i < len(value); i++ {
		if c := value[i]; c < 0x20 && c != '\t' || c >= 0x7f {
			return ""
		}
	}
	return value
}

func first(header http.Header, name string) string {
	if lines := header[name]; len(lines) > 0 {
		item, _, _ := strings.Cut(text(lines[0]), ",")
		return strings.TrimSpace(item)
	}
	return ""
}

func last(header http.Header, name string) string {
	if lines := header[name]; len(lines) > 0 {
		line := text(lines[len(lines)-1])
		return strings.TrimSpace(line[strings.LastIndexByte(line, ',')+1:])
	}
	return ""
}

func (b *Builder) Build(header http.Header, target string) string {
	host, scheme := "", "http"
	if b.TrustForwarded {
		if forwarded := last(header, "X-Forwarded-Host"); b.wellFormed(forwarded) {
			host = forwarded
		}
		if forwarded, ok := httpauth.CanonicalScheme(last(header, "X-Forwarded-Proto")); ok {
			scheme = forwarded
		}
	}
	if host == "" {
		if own := first(header, "Host"); b.wellFormed(own) {
			host = own
		} else {
			host = fallbackHost
		}
	}
	return scheme + "://" + host + PathAndQuery(target)
}

func PathAndQuery(target string) string {
	target, _, _ = strings.Cut(target, "#")
	if strings.HasPrefix(target, "/") || target == "*" {
		return target
	}
	if i := strings.Index(target, "://"); i >= 0 {
		rest := target[i+len("://"):]
		at := strings.IndexAny(rest, "/?")
		if at < 0 {
			return "/"
		}
		return rest[at:]
	}
	return "/"
}
