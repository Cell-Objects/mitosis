package requesturl

import (
	"net/http"
	"net/netip"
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
		line := lines[len(lines)-1]
		return strings.TrimSpace(text(line[strings.LastIndexByte(line, ',')+1:]))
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

func (b *Builder) Visitor(header http.Header, remote string) string {
	if b.TrustForwarded {
		if ip, ok := Named(header, "X-Forwarded-For"); ok {
			return ip
		}
	}
	ip, _ := address(remote)
	return ip
}

func Named(header http.Header, name string) (string, bool) { return address(last(header, name)) }

func address(text string) (string, bool) {
	at, err := netip.ParseAddrPort(text)
	ip := at.Addr()
	if err != nil {
		inside, opened := strings.CutPrefix(text, "[")
		inside, closed := strings.CutSuffix(inside, "]")
		if ip, err = netip.ParseAddr(inside); err != nil || opened != closed || opened && ip.Is4() {
			return "", false
		}
	}
	return ip.Unmap().WithZone("").String(), true
}

func PathAndQuery(target string) string {
	target, _, _ = strings.Cut(target, "#")
	if strings.HasPrefix(target, "/") {
		return target
	}
	if _, rest, absolute := strings.Cut(target, "://"); absolute {
		if at := strings.IndexAny(rest, "/?"); at >= 0 {
			return "/" + strings.TrimPrefix(rest[at:], "/")
		}
	}
	return "/"
}
