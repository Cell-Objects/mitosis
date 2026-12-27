package ingress

import (
	"net/http"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/Cell-Objects/mitosis-go/go/internal/ingress/reply"
	"github.com/Cell-Objects/mitosis-go/go/internal/ingress/requesturl"
)

const maxAddress = 16 << 10

var methods = map[string]bool{
	http.MethodGet: true, http.MethodHead: true, http.MethodPost: true, http.MethodPut: true,
	http.MethodDelete: true, http.MethodPatch: true, http.MethodOptions: true,
}

const connectingIP, realIP = "Cf-Connecting-Ip", "X-Real-Ip"

const country = "Cf-Ipcountry"

var claims = []string{connectingIP, realIP, country, "Cf-Connecting-Ipv6", "Cf-Pseudo-Ipv4", "True-Client-Ip", "Cf-Access-Authenticated-User-Email"}

func (x *exchange) settle() bool {
	switch {
	case tooManyHeaders(x.header):
		x.headTooLarge()
		return false
	case len(x.r.RequestURI) > maxAddress:
		x.sentence(http.StatusRequestURITooLong, reply.Fixed("the address is longer than 16 KiB"))
		return false
	case !methods[x.r.Method]:
		x.sentence(http.StatusNotImplemented, reply.Fixed("this method is not served here"))
		return false
	case !utf8.ValidString(x.r.RequestURI):
		x.sentence(http.StatusBadRequest, reply.Fixed("the address is not valid UTF-8"))
		return false
	}
	urls := x.server.config.URLs
	visitor := urls.Visitor(x.header, x.r.RemoteAddr)
	x.compareNames(visitor)
	for name := range x.header {
		if slices.Contains(claims, http.CanonicalHeaderKey(strings.ReplaceAll(name, "_", "-"))) && (name != country || !urls.TrustForwarded) {
			delete(x.header, name)
		}
	}
	x.header[connectingIP], x.header[realIP] = []string{visitor}, []string{visitor}
	x.host, x.url = x.r.Host, urls.Build(x.header, x.r.RequestURI)
	return true
}

func (x *exchange) compareNames(visitor string) {
	trusted := x.server.config.URLs.TrustForwarded
	for _, name := range []string{"X-Forwarded-For", connectingIP, realIP} {
		named, ok := requesturl.Named(x.header, name)
		if !ok || named == visitor {
			continue
		}
		x.server.otherName.Do(func() {
			if trusted {
				x.server.config.Log.Warn("a request names another visitor than the application reads. If your proxy wrote it, the application takes one "+
					"address for many visitors: the proxy has to write the visitor into X-Forwarded-For, as the last address. If the visitor "+
					"wrote it himself, all is well", "event", "visitor_named_elsewhere", "header", name, "named", named, "visitor", visitor)
				return
			}
			x.server.config.Log.Warn("a request names its visitor, and this node believes only the connection. If a proxy stands in front, the "+
				"application takes the proxy's address for every visitor's: the proxy has to write the visitor into X-Forwarded-For, and the "+
				"node has to start with --trust-forwarded-headers. If none does, the visitor wrote it himself, and all is well",
				"event", "forwarded_headers_ignored", "header", name, "named", named, "visitor", visitor)
		})
		return
	}
}
